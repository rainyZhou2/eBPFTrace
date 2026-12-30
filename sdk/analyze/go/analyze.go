// SPDX-License-Identifier: Apache-2.0
// Package etrace analyzes sealed evidence without starting a collector.
package etrace

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"syscall"
	"time"
	"unicode/utf8"
)

type Code int32

const (
	Invalid Code = 1 + iota
	Unsupported
	Limit
	Cancelled
	Deadline
	IO
	Internal
	Busy
	Denied
)

func (c Code) Error() string { return fmt.Sprintf("etrace analysis code %d", c) }
func (c Code) Unwrap() error {
	switch c {
	case Cancelled:
		return context.Canceled
	case Deadline:
		return context.DeadlineExceeded
	}
	return nil
}

type Config struct {
	MaxInputBytes  uint64
	MaxResultBytes uint64
	MaxInflight    uint32
	MaxTimeout     time.Duration
}

func (c Config) checked() (Config, error) {
	if c.MaxInputBytes == 0 {
		c.MaxInputBytes = 4 << 30
	}
	if c.MaxResultBytes == 0 {
		c.MaxResultBytes = 8 << 20
	}
	if c.MaxInflight == 0 {
		c.MaxInflight = 2
	}
	if c.MaxTimeout == 0 {
		c.MaxTimeout = 30 * time.Second
	}
	if c.MaxInputBytes > 4<<30 || c.MaxResultBytes > 8<<20 || c.MaxInflight > 64 ||
		c.MaxTimeout < time.Millisecond || c.MaxTimeout > 5*time.Minute {
		return Config{}, Invalid
	}
	return c, nil
}

type EventID struct {
	SourceInstance string `json:"source_instance"`
	Sequence       uint64 `json:"sequence,string"`
}

// ResourceIdentity names one generation of a resource. OpaqueID holds raw bytes.
type ResourceIdentity struct {
	Kind       string `json:"kind"`
	Scope      string `json:"scope"`
	OpaqueID   []byte `json:"opaque_id"`
	Generation uint64 `json:"generation,string"`
}

// ImpactFilter selects resource impact in a derived archive. Zero cutoff uses the end of each window.
type ImpactFilter struct {
	Resource         ResourceIdentity `json:"resource"`
	IncludeExposures bool             `json:"include_exposures"`
	InputCutoffNS    int64            `json:"input_cutoff_ns,string,omitempty"`
}

func (f *ImpactFilter) valid() bool {
	id := f.Resource
	return f.InputCutoffNS >= 0 && id.Generation != 0 && len(id.OpaqueID) > 0 && len(id.OpaqueID) <= 256 &&
		len(id.Kind) > 0 && len(id.Kind) <= 64 && utf8.ValidString(id.Kind) &&
		len(id.Scope) > 0 && len(id.Scope) <= 256 && utf8.ValidString(id.Scope)
}

type Options struct {
	Mode      string
	InputKind string
	Timeout   time.Duration
	Target    *EventID
	Window    *uint32
	Impact    *ImpactFilter
}

const (
	ExactReplay = "exact"
	Derive      = "derive"
	Archive     = "archive"
	WindowPB    = "window_pb"
	ImpactPB    = "impact_pb"
	Complete    = "COMPLETE"
	Partial     = "PARTIAL"
)

type request struct {
	Schema    string        `json:"schema"`
	Format    string        `json:"format"`
	Mode      string        `json:"mode"`
	InputKind string        `json:"input_kind"`
	TimeoutMS int64         `json:"timeout_ms"`
	Target    *EventID      `json:"target,omitempty"`
	Window    *uint32       `json:"window,omitempty"`
	Impact    *ImpactFilter `json:"impact,omitempty"`
}

func prepare(ctx context.Context, opts Options, cfg Config) (request, error) {
	if err := ctx.Err(); err != nil {
		return request{}, err
	}
	if opts.Mode == "" {
		opts.Mode = ExactReplay
	}
	if opts.InputKind == "" {
		opts.InputKind = Archive
	}
	if opts.Mode != ExactReplay && opts.Mode != Derive || opts.Timeout < 0 ||
		opts.Impact != nil && (opts.Mode != Derive || opts.Target != nil || !opts.Impact.valid()) ||
		opts.Target != nil && (opts.Mode != Derive || opts.Target.Sequence == 0 || len(opts.Target.SourceInstance) == 0 ||
			len(opts.Target.SourceInstance) > 256 || !utf8.ValidString(opts.Target.SourceInstance)) ||
		opts.Window != nil && (opts.Mode != ExactReplay || *opts.Window >= 65536) {
		return request{}, Invalid
	}
	switch opts.InputKind {
	case Archive:
	case WindowPB, ImpactPB:
		if opts.Mode != ExactReplay || opts.Window != nil {
			return request{}, Invalid
		}
	default:
		return request{}, Unsupported
	}
	timeout := cfg.MaxTimeout
	if opts.Timeout != 0 {
		timeout = min(timeout, opts.Timeout)
	}
	if end, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(end))
	}
	if timeout < time.Millisecond {
		return request{}, context.DeadlineExceeded
	}
	return request{
		Schema: "etrace.analyze/v1", Format: "json", Mode: opts.Mode, InputKind: opts.InputKind,
		TimeoutMS: timeout.Milliseconds(), Target: opts.Target, Window: opts.Window, Impact: opts.Impact,
	}, nil
}

type Nanoseconds uint64

func (n *Nanoseconds) UnmarshalJSON(data []byte) error {
	var text string
	if json.Unmarshal(data, &text) != nil || text == "" {
		return Invalid
	}
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return Invalid
	}
	*n = Nanoseconds(value)
	return nil
}

type Claim struct {
	Subject      string    `json:"subject"`
	Relation     string    `json:"relation"`
	Grade        string    `json:"grade"`
	ID           string    `json:"claim_id"`
	Kind         string    `json:"kind"`
	Level        string    `json:"level"`
	State        string    `json:"state"`
	EvidenceRefs []EventID `json:"evidence_refs"`
}
type Result struct {
	Schema             string                  `json:"schema"`
	Kind               string                  `json:"kind"`
	Status             string                  `json:"status"`
	ProvenanceVerified bool                    `json:"provenance_verified"`
	JobID              string                  `json:"job_id"`
	Revision           string                  `json:"revision"`
	Target             *EventID                `json:"target"`
	Claims             []Claim                 `json:"claims"`
	Metrics            map[string]*Nanoseconds `json:"metrics"`
	MissingEvidence    []string                `json:"missing_evidence"`
	Windows            []json.RawMessage       `json:"windows"`
	Raw                json.RawMessage         `json:"-"`
}

func parse(data []byte) (*Result, error) {
	var result Result
	if !utf8.Valid(data) {
		return nil, Invalid
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("%w: invalid JSON result", Invalid)
	}
	if result.Schema != "etrace.result/v1" {
		return nil, Unsupported
	}
	if result.Status == "" || result.Metrics == nil || result.Claims == nil || result.MissingEvidence == nil {
		return nil, Invalid
	}
	result.Raw = data
	return &result, nil
}

func openFile(path string, limit uint64) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil {
		if !info.Mode().IsRegular() {
			err = Invalid
		} else if uint64(info.Size()) > limit {
			err = Limit
		}
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}
