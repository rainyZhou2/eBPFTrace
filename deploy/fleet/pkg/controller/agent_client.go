package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type PIDResolver func(ctx context.Context, nodeName, podUID, containerID string) (uint32, error)

type SessionBindRequest struct {
	ClusterTier     string   `json:"cluster_tier"`
	TargetPID       uint32   `json:"target_pid"`
	LinuxEvents     bool     `json:"linux_events"`
	Adaptive        bool     `json:"adaptive"`
	AutoFollowups   bool     `json:"auto_followups"`
	AllowedProbes   []string `json:"allowed_probes"`
	SDKSocket       string   `json:"sdk_socket,omitempty"`
	EventsPerSecond uint32   `json:"events_per_second,omitempty"`
	TriggerWaitNs   uint64   `json:"trigger_wait_ns,omitempty"`
	TriggerP99Ns    uint64   `json:"trigger_p99_ns,omitempty"`
	TriggerStepNs   uint64   `json:"trigger_step_ns,omitempty"`
	TriggerTtftNs   uint64   `json:"trigger_ttft_ns,omitempty"`
	TriggerTpotNs   uint64   `json:"trigger_tpot_ns,omitempty"`
}

type AgentControlStatus struct {
	Node           string `json:"node"`
	AdaptiveFrozen bool   `json:"adaptive_frozen"`
	SpoolBytes     uint64 `json:"spool_bytes"`
}

func defaultHTTPClient(c *http.Client) *http.Client {
	if c != nil {
		return c
	}
	return &http.Client{Timeout: 10 * time.Second}
}

func bindAgentSession(ctx context.Context, hc *http.Client, baseURL, token, jobID string, payload SessionBindRequest) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut,
		strings.TrimRight(baseURL, "/")+"/api/v1/control/sessions/"+jobID, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := defaultHTTPClient(hc).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("agent bind session %s: status %d: %s", jobID, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func unbindAgentSession(ctx context.Context, hc *http.Client, baseURL, token, jobID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete,
		strings.TrimRight(baseURL, "/")+"/api/v1/control/sessions/"+jobID, nil)
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := defaultHTTPClient(hc).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode < 300 {
		return nil
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	return fmt.Errorf("agent unbind session %s: status %d: %s", jobID, resp.StatusCode, strings.TrimSpace(string(msg)))
}

func setAgentCAIFrozen(ctx context.Context, hc *http.Client, baseURL, token string, frozen bool) error {
	raw, _ := json.Marshal(map[string]bool{"adaptive_frozen": frozen})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(baseURL, "/")+"/api/v1/control/cai", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := defaultHTTPClient(hc).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("agent set cai frozen=%v: status %d: %s", frozen, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func fetchAgentStatus(ctx context.Context, hc *http.Client, baseURL, token string) (AgentControlStatus, error) {
	var st AgentControlStatus
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		strings.TrimRight(baseURL, "/")+"/api/v1/control/status", nil)
	if err != nil {
		return st, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := defaultHTTPClient(hc).Do(req)
	if err != nil {
		return st, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return st, fmt.Errorf("agent status: %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return st, err
	}
	return st, nil
}

func archiveTerminalDiagnosis(ctx context.Context, hc *http.Client, queryURL, token, jobID string, beginNs, endNs int64) (string, string, error) {
	body, _ := json.Marshal(map[string]interface{}{
		"job_id":   jobID,
		"begin_ns": strconv.FormatInt(beginNs, 10),
		"end_ns":   strconv.FormatInt(endNs, 10),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(queryURL, "/")+"/api/v1/diagnoses", bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "terminal-"+jobID)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := defaultHTTPClient(hc).Do(req)
	if err != nil {
		return "", "", err
	}
	rawSubmit, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return "", "", fmt.Errorf("submit terminal diagnosis: status %d: %s", resp.StatusCode, strings.TrimSpace(string(rawSubmit)))
	}
	var submitObj map[string]interface{}
	_ = json.Unmarshal(rawSubmit, &submitObj)
	diagID, _ := submitObj["diagnosis_id"].(string)
	if diagID == "" {
		diagID, _ = submitObj["id"].(string)
	}
	if diagID == "" {
		return "", string(rawSubmit), fmt.Errorf("query response missing diagnosis_id")
	}

	getReq, err := http.NewRequestWithContext(ctx, http.MethodGet,
		strings.TrimRight(queryURL, "/")+"/api/v1/diagnoses/"+diagID, nil)
	if err != nil {
		return diagID, string(rawSubmit), nil
	}
	if token != "" {
		getReq.Header.Set("Authorization", "Bearer "+token)
	}
	getResp, err := defaultHTTPClient(hc).Do(getReq)
	if err != nil {
		return diagID, string(rawSubmit), nil
	}
	defer getResp.Body.Close()
	if getResp.StatusCode == http.StatusOK {
		snapBytes, _ := io.ReadAll(io.LimitReader(getResp.Body, 2<<20))
		if len(snapBytes) > 0 {
			return diagID, string(snapBytes), nil
		}
	}
	return diagID, string(rawSubmit), nil
}

// HostProcPIDResolver resolves a container's host root TGID by scanning <procRoot>/<pid>/cgroup
// for the container runtime ID or Pod UID.
func HostProcPIDResolver(procRoot string) PIDResolver {
	if procRoot == "" {
		procRoot = "/proc"
	}
	return func(_ context.Context, _, podUID, containerID string) (uint32, error) {
		cid := containerID
		if idx := strings.Index(cid, "://"); idx >= 0 {
			cid = cid[idx+3:]
		}
		entries, err := os.ReadDir(procRoot)
		if err != nil {
			return 0, err
		}
		var best uint32
		for _, ent := range entries {
			if !ent.IsDir() {
				continue
			}
			pid64, err := strconv.ParseUint(ent.Name(), 10, 32)
			if err != nil || pid64 == 0 {
				continue
			}
			cg, err := os.ReadFile(filepath.Join(procRoot, ent.Name(), "cgroup"))
			if err != nil {
				continue
			}
			text := string(cg)
			if (cid != "" && strings.Contains(text, cid)) || (podUID != "" && strings.Contains(text, podUID)) {
				p := uint32(pid64)
				if best == 0 || p < best {
					best = p
				}
			}
		}
		return best, nil
	}
}

func shortDigest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:6])
}
