package controller

import (
	"context"
	"fmt"
	"net/http"
	"path"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	fleetv1alpha1 "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/webhook"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

type CausalityPolicyReconciler struct {
	Client          client.Client
	APIReader       client.Reader
	AgentNamespace  string
	HTTPClient      *http.Client
	QueryClient     *http.Client
	ControlToken    string
	Tenant          string
	QueryBaseURL    string
	SocketBaseDir   string
	ControlPort     int
	AgentURLForNode func(nodeName string) string
	ResolvePID      PIDResolver
}

func jobIDForPod(pod *corev1.Pod) string {
	if j := pod.Annotations[webhook.AnnotationJobID]; j != "" {
		return j
	}
	return fmt.Sprintf("pod-%s-%s", pod.Name, shortDigest(string(pod.UID)+":"+pod.Name))
}

func (r *CausalityPolicyReconciler) resolveTargetPID(ctx context.Context, pod *corev1.Pod, cid string) (uint32, error) {
	if raw, ok := pod.Annotations["etrace.io/target-pid"]; ok {
		v, err := strconv.ParseUint(raw, 10, 31)
		if err != nil || v == 0 {
			return 0, fmt.Errorf("invalid etrace.io/target-pid")
		}
		return uint32(v), nil
	}
	if r.ResolvePID == nil {
		return 0, fmt.Errorf("missing etrace.io/target-pid (host PID)")
	}
	pid, err := r.ResolvePID(ctx, pod.Spec.NodeName, string(pod.UID), cid)
	if err != nil || pid == 0 || pid > 1<<31-1 {
		return 0, fmt.Errorf("host PID unavailable")
	}
	return pid, nil
}

func targetContainer(p *corev1.Pod) string {
	name := p.Annotations["etrace.io/target-container"]
	if name == "" && len(p.Spec.Containers) > 0 {
		name = p.Spec.Containers[0].Name
	}
	for _, c := range p.Status.ContainerStatuses {
		if (name == "" || name == c.Name) && c.State.Terminated == nil && c.State.Waiting == nil {
			return c.ContainerID
		}
	}
	return ""
}

func (d *agentDirectory) unbind(ctx context.Context, b fleetv1alpha1.ActiveProbeBinding) error {
	r := d.reconciler
	u, err := d.lookup(ctx, b.NodeName)
	if err != nil {
		return err
	}
	return unbindAgentSession(ctx, r.HTTPClient, u, r.ControlToken, b.JobID, b.BindingID)
}

func (r *CausalityPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var policy fleetv1alpha1.CausalityPolicy
	if err := r.Client.Get(ctx, req.NamespacedName, &policy); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	selector, err := metav1.LabelSelectorAsSelector(&policy.Spec.PodSelector)
	if err != nil {
		return ctrl.Result{}, err
	}

	var pods corev1.PodList
	if err := r.Client.List(ctx, &pods, client.InNamespace(policy.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return ctrl.Result{}, err
	}

	if policy.Spec.BindingMode == "multi" || len(policy.Status.BindingPages) > 0 || controllerutil.ContainsFinalizer(&policy, bindingFinalizer) {
		return r.reconcileBindings(ctx, &policy, pods.Items)
	}
	prevByPod := make(map[string]fleetv1alpha1.ActiveProbeBinding, len(policy.Status.ActiveBindings))
	for _, b := range policy.Status.ActiveBindings {
		prevByPod[b.PodName] = b
	}
	archivedSet := make(map[string]bool, len(policy.Status.ArchivedDiagnoses))
	for _, a := range policy.Status.ArchivedDiagnoses {
		archivedSet[a.PodName+":"+a.JobID+":"+a.PodUID] = true
	}

	agents := agentDirectory{reconciler: r, namespace: policy.Namespace}
	failures := map[string]string{}
	sort.Slice(pods.Items, func(i, j int) bool { return pods.Items[i].Name < pods.Items[j].Name })
	desired := map[string]fleetv1alpha1.ActiveProbeBinding{}
	owners := map[string]string{}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase != corev1.PodRunning || !pod.DeletionTimestamp.IsZero() || !policy.DeletionTimestamp.IsZero() {
			continue
		}
		jobID := jobIDForPod(pod)
		if !webhook.ValidJobID(jobID) || pod.Spec.NodeName == "" || pod.UID == "" {
			failures[pod.Name] = "missing or invalid job, node or Pod identity"
			continue
		}
		switch policy.Spec.BindingMode {
		case "", "single":
		default:
			failures[pod.Name] = "unknown binding mode"
			continue
		}
		cid := targetContainer(pod)
		if cid == "" {
			failures[pod.Name] = "target container unavailable"
			continue
		}
		pid, err := r.resolveTargetPID(ctx, pod, cid)
		if err != nil {
			failures[pod.Name] = err.Error()
			continue
		}
		key := pod.Spec.NodeName + "/" + jobID
		if other, ok := owners[key]; ok {
			failures[pod.Name] = "multiple target pods for the same job on one node"
			failures[other] = failures[pod.Name]
			delete(desired, other)
			continue
		}
		owners[key] = pod.Name
		id := shortDigest(strings.Join([]string{string(policy.UID), policy.Namespace, policy.Name, string(pod.UID), cid, jobID, pod.Spec.NodeName, fmt.Sprint(pid)}, "/"))
		desired[pod.Name] = fleetv1alpha1.ActiveProbeBinding{PodName: pod.Name, PodUID: string(pod.UID), ContainerID: cid, NodeName: pod.Spec.NodeName, JobID: jobID, TargetPID: int32(pid), BindingID: id}
	}
	var nextActive []fleetv1alpha1.ActiveProbeBinding
	nextArchived := append([]fleetv1alpha1.ArchivedDiagnosis(nil), policy.Status.ArchivedDiagnoses...)

	sockRoot := r.SocketBaseDir
	if sockRoot == "" {
		sockRoot = "/var/run/etrace/jobs"
	}

	for _, prev := range policy.Status.ActiveBindings {
		if d, ok := desired[prev.PodName]; ok && d.BindingID == prev.BindingID {
			continue
		}
		if err := agents.unbind(ctx, prev); err != nil {
			nextActive = append(nextActive, prev)
			failures[prev.PodName] = "Agent unbind pending"
			delete(desired, prev.PodName)
		}
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		jobID := jobIDForPod(pod)
		if !webhook.ValidJobID(jobID) || !policy.DeletionTimestamp.IsZero() {
			continue
		}
		switch pod.Status.Phase {
		case corev1.PodRunning:
			binding, ok := desired[pod.Name]
			if !ok {
				continue
			}
			prev, wasBound := prevByPod[pod.Name]
			agentURL, err := agents.lookup(ctx, pod.Spec.NodeName)
			if err != nil {
				if wasBound && prev.BindingID == binding.BindingID {
					nextActive = append(nextActive, prev)
				}
				failures[pod.Name] = "same-node Agent unavailable"
				continue
			}
			sdkSock := ""
			if pod.Annotations[webhook.AnnotationInjected] == "true" {
				sdkSock = path.Join(sockRoot, jobID, "events.sock")
			}
			bindReq := sessionRequest(policy.Spec, binding, sdkSock)
			if err := bindAgentSession(ctx, r.HTTPClient, agentURL, r.ControlToken, jobID, bindReq); err != nil {
				if wasBound && prev.BindingID == binding.BindingID {
					nextActive = append(nextActive, prev)
				}
				failures[pod.Name] = "Agent bind failed, check PID, container, TLS and local probe policy"
				continue
			}
			binding.BoundAt = metav1.Now()
			if wasBound && prev.BindingID == binding.BindingID {
				binding.BoundAt = prev.BoundAt
			}
			nextActive = append(nextActive, binding)
		case corev1.PodSucceeded, corev1.PodFailed:
			if err := r.archiveTerminal(ctx, &policy, pod, jobID, archivedSet, &nextArchived, failures); err != nil {
				return ctrl.Result{}, err
			}
		}
	}

	sort.Slice(nextActive, func(i, j int) bool { return nextActive[i].PodName < nextActive[j].PodName })
	if len(failures) == 0 {
		failures = nil
	}
	status := fleetv1alpha1.CausalityPolicyStatus{Generation: policy.Status.Generation, ActiveBindings: nextActive, ArchivedDiagnoses: nextArchived, BindingErrors: failures}
	if !reflect.DeepEqual(status, policy.Status) {
		policy.Status = status
		if err := r.Client.Status().Update(ctx, &policy); err != nil {
			return ctrl.Result{}, err
		}
	}
	if len(failures) > 0 {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	if len(nextActive) > 0 {
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}
	return ctrl.Result{}, nil
}

func sessionRequest(spec fleetv1alpha1.CausalityPolicySpec, binding fleetv1alpha1.ActiveProbeBinding, sdkSock string) SessionBindRequest {
	return SessionBindRequest{
		ClusterTier: spec.ClusterTier,
		TargetPID:   uint32(binding.TargetPID), PodUID: binding.PodUID, ContainerID: binding.ContainerID, BindingID: binding.BindingID,
		LinuxEvents:     true,
		Adaptive:        true,
		AutoFollowups:   spec.AutoFollowups,
		AllowedProbes:   spec.AllowedProbes,
		SDKSocket:       sdkSock,
		EventsPerSecond: uint32(max(int32(0), spec.EventsPerSecond)),
		TriggerWaitNs:   uint64(max(int64(0), spec.TriggerWaitNs)),
		TriggerP99Ns:    uint64(max(int64(0), spec.TriggerP99Ns)),
		TriggerStepNs:   uint64(max(int64(0), spec.TriggerStepNs)),
		TriggerTtftNs:   uint64(max(int64(0), spec.TriggerTtftNs)),
		TriggerTpotNs:   uint64(max(int64(0), spec.TriggerTpotNs)),
	}
}

func (r *CausalityPolicyReconciler) archiveTerminal(ctx context.Context, policy *fleetv1alpha1.CausalityPolicy, pod *corev1.Pod, jobID string, archivedSet map[string]bool, nextArchived *[]fleetv1alpha1.ArchivedDiagnosis, failures map[string]string) error {
	if failures[pod.Name] != "" {
		return nil
	}
	archKey := pod.Name + ":" + jobID + ":" + string(pod.UID)
	if policy.Spec.ArchiveOnTerminal && r.QueryBaseURL != "" && !archivedSet[archKey] {
		endTime := terminalTime(pod)
		if endTime.IsZero() || time.Since(endTime) > 15*time.Minute {
			failures[pod.Name] = "missing or expired terminal time"
			return nil
		}
		startTime := endTime.Add(-15 * time.Minute)
		if pod.CreationTimestamp.Time.After(startTime) {
			startTime = pod.CreationTimestamp.Time
		}
		writer, err := webhook.JobWriter(ctx, r.Client, policy.Namespace, r.Tenant, jobID)
		if err != nil {
			failures[pod.Name] = "terminal archive requires a valid local job Secret"
			return nil
		}
		diagID, snapJSON, err := archiveTerminalDiagnosis(
			ctx, r.QueryClient, r.QueryBaseURL, writer, jobID, string(pod.UID), pod.Spec.NodeName,
			startTime.UnixNano(), endTime.UnixNano(),
		)
		if err != nil {
			failures[pod.Name] = "terminal diagnosis pending or unavailable"
			return nil
		}
		cmName := "etrace-diag-" + shortDigest(policy.Name+":"+archKey)
		snapCM := corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: policy.Namespace,
				Labels: map[string]string{
					"app.kubernetes.io/managed-by": "etrace-operator",
					"etrace.io/policy":             policy.Name,
				},
			},
			Data: map[string]string{
				"job_id":         jobID,
				"pod_name":       pod.Name,
				"pod_phase":      string(pod.Status.Phase),
				"diagnosis_id":   diagID,
				"diagnosis.json": snapJSON,
			},
		}
		if policy.UID != "" {
			snapCM.OwnerReferences = []metav1.OwnerReference{
				{
					APIVersion: fleetv1alpha1.GroupVersion.String(),
					Kind:       "CausalityPolicy",
					Name:       policy.Name,
					UID:        policy.UID,
				},
			}
		}
		if err := r.Client.Create(ctx, &snapCM); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return err
			}
			var found corev1.ConfigMap
			if err := r.Client.Get(ctx, client.ObjectKeyFromObject(&snapCM), &found); err != nil {
				return err
			}
			if !reflect.DeepEqual(found.Data, snapCM.Data) || !reflect.DeepEqual(found.OwnerReferences, snapCM.OwnerReferences) {
				failures[pod.Name] = "terminal snapshot name conflict"
				return nil
			}
		}
		archivedSet[archKey] = true
		*nextArchived = append(*nextArchived, fleetv1alpha1.ArchivedDiagnosis{
			PodName:           pod.Name,
			PodUID:            string(pod.UID),
			JobID:             jobID,
			PodPhase:          string(pod.Status.Phase),
			DiagnosisID:       diagID,
			SnapshotConfigMap: cmName,
			ArchivedAt:        metav1.Now(),
		})
	}
	return nil
}
