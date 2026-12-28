// SPDX-License-Identifier: Apache-2.0

// Package minio records bounded, host-local target callbacks for the eTrace storage bridge.
package minio

import (
	"fmt"
	"hash/crc32"
	"io"
	"regexp"
	"strings"
	"sync"
)

var token = regexp.MustCompile(`^[A-Za-z0-9._:+-]{1,128}$`)

type Scope struct{ Job, Cluster, Capture, Snapshot, Host, Boot string }
type Device struct {
	Target, Device, Fragment, Role     string
	DeviceGeneration, TargetGeneration uint64
}
type Ref struct {
	ID         string
	Generation uint64
}

// Recorder must not be copied. Only Seal writes to the caller's local stream.
type Recorder struct {
	mu           sync.Mutex
	rows         []string
	size         int
	closed, lost bool
}

func New(scope Scope) (*Recorder, error) {
	r := &Recorder{}
	if !r.append("ETRACE_STORAGE_1", scope.Job, scope.Cluster, scope.Capture, scope.Snapshot, scope.Host, scope.Boot, "server") {
		return nil, fmt.Errorf("invalid device scope")
	}
	return r, nil
}

func (r *Recorder) append(fields ...any) bool {
	var line strings.Builder
	for i, field := range fields {
		s := fmt.Sprint(field)
		if !(i == 14 && fields[0] == "TARGET" && s == "") && !token.MatchString(s) {
			return r.reject()
		}
		if i > 0 {
			line.WriteByte('\t')
		}
		line.WriteString(s)
	}
	line.WriteByte('\n')
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.lost || line.Len() > 16384 || len(r.rows) >= 65537 || r.size+line.Len()+64 > 32<<20 {
		r.lost = true
		return false
	}
	r.rows = append(r.rows, line.String())
	r.size += line.Len()
	return true
}

func (r *Recorder) reject() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lost = true
	return false
}

// Open binds a local operation to a tokenized wire request from the authenticated handler.
func (r *Recorder) Open(id, request string, attempt uint64, device Device, offset, length uint64,
	operation string, buffered bool, retryOf string, backoffNS uint64) bool {
	if attempt == 0 || length == 0 || operation != "WRITE" && operation != "READ" || buffered && operation != "WRITE" {
		return r.reject()
	}
	flag := 0
	if buffered {
		flag = 1
	}
	return r.append("TARGET", id, request, attempt, device.Target, device.Device, device.DeviceGeneration,
		device.TargetGeneration, device.Fragment, device.Role, offset, length, operation, flag, retryOf, backoffNS)
}

func (r *Recorder) Dirty(id string, page Ref, offset, length, ns uint64) bool {
	return r.append("DIRTY", id, page.ID, page.Generation, offset, length, ns)
}
func (r *Recorder) Writeback(id string, page Ref, writeback string, ns uint64) bool {
	return r.append("PAGE_WRITEBACK", id, page.ID, page.Generation, writeback, ns)
}
func (r *Recorder) Submit(bio Ref, offset, length, ns uint64, operations ...string) bool {
	if len(operations) == 0 || len(operations) > 64 {
		return r.reject()
	}
	fields := []any{"BIO_SUBMIT", bio.ID, bio.Generation, offset, length, ns}
	for _, id := range operations {
		fields = append(fields, id)
	}
	return r.append(fields...)
}
func (r *Recorder) Dispatch(bio Ref, ns uint64) bool {
	return r.append("BIO_DISPATCH", bio.ID, bio.Generation, ns)
}
func (r *Recorder) Complete(bio Ref, ns uint64, status string, transferred uint64) bool {
	if (status == "SATISFIED") != (transferred > 0) {
		return r.reject()
	}
	return r.append("BIO_END", bio.ID, bio.Generation, ns, status, transferred)
}
func (r *Recorder) Flush(id string, begin, end uint64) bool {
	return r.append("FLUSH", id, begin, end)
}
func (r *Recorder) Confirm(id string, ns uint64) bool { return r.append("CONFIRM", id, ns) }

// Seal requires quiesced producers and a fresh, private destination. Discard partial output on error.
func (r *Recorder) Seal(out io.Writer) error {
	r.mu.Lock()
	if r.lost || r.closed || len(r.rows) < 2 {
		r.mu.Unlock()
		return fmt.Errorf("incomplete device capture")
	}
	r.closed = true
	rows := r.rows
	r.mu.Unlock()
	crc := crc32.NewIEEE()
	combined := io.MultiWriter(out, crc)
	for _, row := range rows {
		if _, err := io.WriteString(combined, row); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(out, "SEAL\t%d\t%d\n", len(rows)-1, crc.Sum32())
	return err
}
