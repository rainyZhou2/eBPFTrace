package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
)

func terminalTime(p *core.Pod) time.Time {
	var end time.Time
	for _, s := range p.Status.ContainerStatuses {
		if t := s.State.Terminated; t != nil && t.FinishedAt.Time.After(end) {
			end = t.FinishedAt.Time
		}
	}
	return end
}

func archiveTerminalDiagnosis(ctx context.Context, hc *http.Client, queryURL, token, jobID, podUID, node string, beginNs, endNs int64) (string, string, error) {
	if token == "" || beginNs <= 0 || endNs <= beginNs || node == "" || podUID == "" {
		return "", "", fmt.Errorf("incomplete terminal identity")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	api := func(path string, body []byte) ([]byte, error) {
		method := http.MethodGet
		if body != nil {
			method = http.MethodPost
		}
		req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(queryURL, "/")+"/api/v1/"+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "terminal-"+shortDigest(podUID+":"+string(body)))
		}
		resp, err := defaultHTTPClient(hc).Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 && resp.StatusCode != 202 {
			return nil, fmt.Errorf("terminal diagnosis HTTP status %d", resp.StatusCode)
		}
		const limit = 900 << 10
		data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		if err != nil || len(data) > limit || !json.Valid(data) {
			return nil, fmt.Errorf("invalid terminal response")
		}
		return data, nil
	}
	window := url.Values{"job_id": {jobID}, "begin_ns": {strconv.FormatInt(beginNs, 10)}, "end_ns": {strconv.FormatInt(endNs, 10)}}
	raw, err := api("targets?"+window.Encode(), nil)
	if err != nil {
		return "", "", err
	}
	var page struct {
		Targets []struct {
			Host  string
			Event json.RawMessage
		}
	}
	if err = json.Unmarshal(raw, &page); err != nil {
		return "", "", err
	}
	var target json.RawMessage
	for _, row := range page.Targets {
		if row.Host == node && len(row.Event) > 0 {
			target = row.Event
			break
		}
	}
	if target == nil {
		return "", "", fmt.Errorf("no target on terminal node")
	}
	body, err := json.Marshal(map[string]any{"job_id": jobID, "begin_ns": window.Get("begin_ns"), "end_ns": window.Get("end_ns"), "target": target})
	if err != nil {
		return "", "", err
	}
	raw, err = api("diagnoses", body)
	if err != nil {
		return "", "", err
	}
	var submission map[string]any
	if err = json.Unmarshal(raw, &submission); err != nil {
		return "", "", err
	}
	id, _ := submission["id"].(string)
	if id == "" {
		id, _ = submission["diagnosis_id"].(string)
	}
	if id == "" || len(id) > 128 || strings.ContainsAny(id, "./?#%") {
		return "", "", fmt.Errorf("invalid diagnosis id")
	}
	snapshot, err := api("diagnoses/"+id, nil)
	if err != nil {
		return "", "", err
	}
	var report map[string]any
	if err = json.Unmarshal(snapshot, &report); err != nil {
		return "", "", err
	}
	if report["status"] != "COMPLETE" && report["status"] != "PARTIAL" && report["status"] != "FAILED" {
		return "", "", fmt.Errorf("diagnosis has not finished")
	}
	if report["job_id"] != nil && report["job_id"] != jobID || report["diagnosis_id"] != nil && report["diagnosis_id"] != id {
		return "", "", fmt.Errorf("terminal identity mismatch")
	}
	return id, string(snapshot), nil
}
