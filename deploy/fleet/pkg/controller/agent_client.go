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
	PodUID          string   `json:"pod_uid,omitempty"`
	ContainerID     string   `json:"container_id,omitempty"`
	BindingID       string   `json:"binding_id,omitempty"`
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
		return fmt.Errorf("agent bind: status %d", resp.StatusCode)
	}
	var receipt struct {
		Bound   bool
		Job     string `json:"job_id"`
		Binding string `json:"binding_id"`
		PID     uint32 `json:"target_pid"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&receipt); err != nil ||
		!receipt.Bound || receipt.Job != jobID || receipt.Binding != payload.BindingID || receipt.PID != payload.TargetPID {
		return fmt.Errorf("agent binding receipt mismatch")
	}
	return nil
}

func unbindAgentSession(ctx context.Context, hc *http.Client, baseURL, token, jobID, bindingID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete,
		strings.TrimRight(baseURL, "/")+"/api/v1/control/sessions/"+jobID, nil)
	if err != nil {
		return err
	}
	if bindingID != "" {
		req.Header.Set("If-Match", bindingID)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := defaultHTTPClient(hc).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusPreconditionFailed || resp.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("agent unbind: status %d", resp.StatusCode)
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
		return fmt.Errorf("agent freeze: status %d", resp.StatusCode)
	}
	var receipt struct {
		Frozen *bool `json:"adaptive_frozen"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&receipt); err != nil || receipt.Frozen == nil || *receipt.Frozen != frozen {
		return fmt.Errorf("agent freeze not acknowledged")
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
		return st, fmt.Errorf("agent status: %d", resp.StatusCode)
	}
	var body struct {
		Node   string  `json:"node"`
		Frozen *bool   `json:"adaptive_frozen"`
		Spool  *uint64 `json:"spool_bytes"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&body); err != nil || body.Frozen == nil || body.Spool == nil {
		return st, fmt.Errorf("incomplete Agent drain status")
	}
	return AgentControlStatus{Node: body.Node, AdaptiveFrozen: *body.Frozen, SpoolBytes: *body.Spool}, nil
}

// HostProcPIDResolver resolves a container's host root TGID by scanning <procRoot>/<pid>/cgroup
// for both the Pod UID and the full container runtime ID.
func HostProcPIDResolver(procRoot string) PIDResolver {
	if procRoot == "" {
		procRoot = "/proc"
	}
	return func(ctx context.Context, _, podUID, containerID string) (uint32, error) {
		cid := containerID
		if idx := strings.Index(cid, "://"); idx >= 0 {
			cid = cid[idx+3:]
		}
		if cid == "" || podUID == "" || strings.ContainsAny(podUID+cid, "/\n\x00") {
			return 0, fmt.Errorf("missing process identity")
		}
		entries, err := os.ReadDir(procRoot)
		if err != nil {
			return 0, err
		}
		var best uint32
		for _, ent := range entries {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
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
			if matchesContainer(text, podUID, cid) {
				p := uint32(pid64)
				if best == 0 || p < best {
					best = p
				}
			}
		}
		if best == 0 {
			return 0, fmt.Errorf("no matching container")
		}
		return best, nil
	}
}

func shortDigest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:6])
}

func matchesContainer(text, uid, cid string) bool {
	for _, line := range strings.Split(text, "\n") {
		if !strings.HasPrefix(line, "0::/") {
			continue
		}
		dir, leaf := filepath.Split(line)
		parent := filepath.Base(dir)
		if parent != "pod"+uid && !strings.HasSuffix(parent, "-pod"+strings.ReplaceAll(uid, "-", "_")+".slice") {
			continue
		}
		return leaf == cid || leaf == "cri-containerd-"+cid+".scope" || leaf == "crio-"+cid+".scope" || leaf == "docker-"+cid+".scope"
	}
	return false
}
