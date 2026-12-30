package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	maxSetEntries = 64
	maxSetBytes   = 256 << 10
	leaseSeconds  = 90
)

type bindingCapabilities struct {
	Node         string   `json:"node"`
	Modes        []string `json:"binding_modes"`
	Features     []string `json:"supported_features"`
	Instance     string   `json:"agent_instance"`
	NodeUID      string   `json:"node_uid"`
	BootID       string   `json:"boot_id"`
	ConfigDigest string   `json:"config_digest"`
	Reasons      []string `json:"reason_codes"`
	Limits       struct {
		Entries int `json:"max_entries"`
		Bytes   int `json:"max_request_bytes"`
		TTL     int `json:"lease_seconds"`
	} `json:"effective_limits"`
}

type bindingClient struct {
	base, token string
	http        *http.Client
	caps        bindingCapabilities
}

type bindingScope struct {
	Tenant       string `json:"tenant"`
	ClusterUID   string `json:"cluster_uid"`
	AttemptID    string `json:"attempt_id"`
	NodeUID      string `json:"node_uid"`
	JobID        string `json:"job_id"`
	ProcessBirth int64  `json:"process_birth"`
	PIDNamespace int64  `json:"pid_namespace"`
}

type bindingRequest struct {
	BindingID     string `json:"binding_id"`
	ControllerUID string `json:"controller_uid"`
	Generation    int64  `json:"generation"`
	RequestID     string `json:"request_id"`
	*bindingScope
	*SessionBindRequest
}

type bindingBatch struct {
	AgentInstance string           `json:"agent_instance"`
	Entries       []bindingRequest `json:"entries"`
}

type bindingReceipt struct {
	BindingID  string `json:"binding_id"`
	Generation int64  `json:"generation"`
	RequestID  string `json:"request_id"`
	Status     string `json:"status"`
	Remaining  int    `json:"remaining_seconds"`
}

func (a *bindingClient) call(ctx context.Context, method, operation string, body []byte, response any) error {
	attempt, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(attempt, method, a.base+"/api/v2/control/"+operation, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("control status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSetBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxSetBytes {
		return errors.New("oversized control response")
	}
	return json.Unmarshal(raw, response)
}

func (d *agentDirectory) negotiate(ctx context.Context, node string) (*bindingClient, string) {
	base, err := d.lookup(ctx, node)
	const unavailable = "multi-binding capability unavailable"
	r := d.reconciler
	if err != nil || r.ControlToken == "" || r.HTTPClient == nil {
		return nil, unavailable
	}
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, unavailable
	}
	hc := *r.HTTPClient
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	a := &bindingClient{http: &hc, base: strings.TrimRight(base, "/"), token: r.ControlToken}
	if err := a.call(ctx, http.MethodGet, "status", nil, &a.caps); err != nil {
		return nil, unavailable
	}
	c := &a.caps
	if c.Node == "" && c.NodeUID == "" {
		return nil, unavailable
	}
	if !slices.Contains(c.Modes, "multi") {
		return nil, "Agent does not advertise multi-binding support"
	}
	if len(c.Reasons) > 0 {
		return nil, "Agent reported binding restrictions"
	}
	if !slices.Contains(c.Features, "binding_sets_v2") || !validDigest(c.ConfigDigest) || c.Instance == "" || len(c.Instance) > 128 || c.BootID == "" || c.NodeUID == "" ||
		c.Limits.Entries < 1 || c.Limits.Bytes < 1 || c.Limits.TTL != leaseSeconds {
		return nil, "no compatible multi-binding protocol advertised"
	}
	c.Limits.Entries = min(c.Limits.Entries, maxSetEntries)
	c.Limits.Bytes = min(c.Limits.Bytes, maxSetBytes)
	return a, ""
}

type encodedBatch struct {
	raw  []byte
	rows []bindingRequest
}

func (a *bindingClient) batches(rows []bindingRequest) ([]encodedBatch, error) {
	var batches []encodedBatch
	for len(rows) > 0 {
		count := min(len(rows), a.caps.Limits.Entries)
		for {
			raw, err := json.Marshal(bindingBatch{a.caps.Instance, rows[:count]})
			if err != nil {
				return nil, err
			}
			if len(raw) <= a.caps.Limits.Bytes {
				batches = append(batches, encodedBatch{raw, rows[:count]})
				rows = rows[count:]
				break
			}
			if count == 1 {
				return nil, errors.New("entry exceeds negotiated limit")
			}
			count /= 2
		}
	}
	return batches, nil
}

func (a *bindingClient) send(ctx context.Context, operation string, rows []bindingRequest) map[string]string {
	result := make(map[string]string, len(rows))
	if len(rows) == 0 {
		return result
	}
	request := time.Now().UnixNano()
	for i := range rows {
		rows[i].RequestID = strconv.FormatInt(request+int64(i), 10)
	}
	batches, err := a.batches(rows)
	if err != nil {
		return result
	}
	for _, batch := range batches {
		raw := batch.raw
		want := make(map[string]bindingRequest, len(batch.rows))
		for _, row := range batch.rows {
			want[row.BindingID] = row
		}
		var response struct {
			Entries []bindingReceipt `json:"entries"`
		}
		err = a.call(ctx, http.MethodPost, operation, raw, &response)
		var netErr *url.Error
		if errors.As(err, &netErr) && ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return result
			case <-time.After(time.Duration(40+rand.IntN(80)) * time.Millisecond):
			}
			response.Entries = nil
			err = a.call(ctx, http.MethodPost, operation, raw, &response)
		}
		if err != nil || len(response.Entries) > len(batch.rows) {
			continue
		}
		for _, ack := range response.Entries {
			expected, ok := want[ack.BindingID]
			if !ok || expected.Generation != ack.Generation || ack.RequestID != expected.RequestID {
				return nil
			}
			if _, duplicate := result[ack.BindingID]; duplicate {
				return nil
			}
			switch ack.Status {
			case "ACTIVE":
				if operation == "unbind" || ack.Remaining <= 0 || ack.Remaining > leaseSeconds {
					return nil
				}
			case "CLOSED":
				if ack.Remaining != 0 {
					return nil
				}
			case "PREPARE", "ERROR":
			default:
				return nil
			}
			result[ack.BindingID] = ack.Status
		}
	}
	return result
}
