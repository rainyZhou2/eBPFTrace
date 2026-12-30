package controller

import (
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"strings"

	fleet "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/webhook"
	core "k8s.io/api/core/v1"
)

type desiredBinding struct {
	lease   bindingLease
	request bindingRequest
}

func bindingID(tenant string, p *fleet.CausalityPolicy, t fleet.ProbeTarget) string {
	raw, _ := json.Marshal([]string{tenant, p.Spec.ClusterUID, t.JobID, p.Spec.AttemptID, string(p.UID),
		t.NodeUID, t.PodUID, t.ContainerID, strconv.FormatInt(int64(t.TargetPID), 10), strconv.FormatInt(t.ProcessBirth, 10), strconv.FormatInt(t.PIDNamespace, 10)})
	return digestBytes(raw)
}

func currentContainer(pod *core.Pod, cid string) bool {
	if pod == nil || pod.Status.Phase != core.PodRunning || !pod.DeletionTimestamp.IsZero() {
		return false
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.ContainerID == cid && status.State.Running != nil && status.State.Terminated == nil && status.State.Waiting == nil {
			return true
		}
	}
	return false
}

func (r *CausalityPolicyReconciler) target(p *fleet.CausalityPolicy, t fleet.ProbeTarget, pod *core.Pod, agent *bindingClient) (desiredBinding, string) {
	var result desiredBinding
	if pod == nil || pod.UID == "" || string(pod.UID) != t.PodUID || pod.Spec.NodeName != t.NodeName || !currentContainer(pod, t.ContainerID) {
		return result, "Pod or container identity unavailable"
	}
	runtime, cid, ok := strings.Cut(t.ContainerID, "://")
	if !ok || (runtime != "containerd" && runtime != "cri-o" && runtime != "docker") || !validDigest(cid) || !webhook.ValidJobID(t.JobID) || t.TargetPID <= 0 || t.ProcessBirth <= 0 || t.PIDNamespace <= 0 {
		return result, "missing approved process identity"
	}
	if agent == nil || agent.caps.NodeUID != t.NodeUID || agent.caps.BootID != t.BootID {
		return result, "node or boot identity mismatch"
	}
	if len(t.Members) > 64 {
		return result, "member limit exceeded"
	}
	for _, m := range t.Members {
		if m.GroupUID == "" || m.MembershipEpoch < 1 || m.Rank < 0 || m.LocalRank < 0 || m.ContextGeneration < 0 {
			return result, "invalid membership"
		}
	}
	socket := ""
	if t.SDKSocket {
		root := r.SocketBaseDir
		if root == "" {
			root = "/var/run/etrace/jobs"
		}
		socket = path.Join(root, t.JobID, fmt.Sprintf("events.%d.sock", t.TargetPID))
		if !path.IsAbs(root) || path.Clean(root) != root || len(socket) >= 108 {
			return result, "invalid per-process SDK socket"
		}
	}
	id := bindingID(r.Tenant, p, t)
	session := sessionRequest(p.Spec, fleet.ActiveProbeBinding{TargetPID: t.TargetPID, PodUID: t.PodUID, ContainerID: t.ContainerID}, socket)
	result.request = bindingRequest{BindingID: id, ControllerUID: string(p.UID), SessionBindRequest: &session,
		bindingScope: &bindingScope{Tenant: r.Tenant, ClusterUID: p.Spec.ClusterUID, JobID: t.JobID, AttemptID: p.Spec.AttemptID,
			NodeUID: t.NodeUID, ProcessBirth: t.ProcessBirth, PIDNamespace: t.PIDNamespace}}
	canonical, err := json.Marshal([]any{result.request, t.Members, agent.caps.ConfigDigest})
	if err != nil || len(canonical) > maxSetBytes {
		return result, "binding policy exceeds limits"
	}
	result.lease = bindingLease{ID: id, NodeName: t.NodeName, NodeUID: t.NodeUID, BootID: t.BootID, PodName: t.PodName, PodUID: t.PodUID,
		ContainerID: t.ContainerID, JobID: t.JobID, PID: t.TargetPID, Config: digestBytes(canonical)}
	return result, ""
}
