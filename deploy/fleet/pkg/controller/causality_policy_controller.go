package controller

import (
	"context"
	"fmt"
	"net/http"
	"path"
	"strconv"
	"time"

	fleetv1alpha1 "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/webhook"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type CausalityPolicyReconciler struct {
	Client          client.Client
	HTTPClient      *http.Client
	ControlToken    string
	QueryToken      string
	QueryBaseURL    string
	SocketBaseDir   string
	ControlPort     int
	AgentURLForNode func(nodeName string) string
	ResolvePID      PIDResolver
}

func (r *CausalityPolicyReconciler) agentURL(ctx context.Context, ns, nodeName string) (string, error) {
	if r.AgentURLForNode != nil {
		if u := r.AgentURLForNode(nodeName); u != "" {
			return u, nil
		}
	}
	port := r.ControlPort
	if port <= 0 {
		port = 9435
	}
	var pods corev1.PodList
	if err := r.Client.List(ctx, &pods, client.InNamespace(ns), client.MatchingLabels{
		"app.kubernetes.io/component": "agent",
	}); err != nil {
		return "", err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName == nodeName && p.Status.PodIP != "" {
			return fmt.Sprintf("https://%s:%d", p.Status.PodIP, port), nil
		}
	}
	return "", fmt.Errorf("no running etrace-agent pod found on node %q", nodeName)
}

func jobIDForPod(pod *corev1.Pod) string {
	if j := pod.Annotations[webhook.AnnotationJobID]; j != "" {
		return j
	}
	return fmt.Sprintf("pod-%s-%s", pod.Name, shortDigest(string(pod.UID)+":"+pod.Name))
}

func (r *CausalityPolicyReconciler) resolveTargetPID(ctx context.Context, pod *corev1.Pod) (uint32, error) {
	if raw := pod.Annotations["etrace.io/target-pid"]; raw != "" {
		if v, err := strconv.ParseUint(raw, 10, 32); err == nil && v > 0 {
			return uint32(v), nil
		}
	}
	var cid string
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.ContainerID != "" {
			cid = cs.ContainerID
			break
		}
	}
	resolver := r.ResolvePID
	if resolver == nil {
		resolver = HostProcPIDResolver("/host/proc")
	}
	return resolver(ctx, pod.Spec.NodeName, string(pod.UID), cid)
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

	prevByPod := make(map[string]fleetv1alpha1.ActiveProbeBinding, len(policy.Status.ActiveBindings))
	for _, b := range policy.Status.ActiveBindings {
		prevByPod[b.PodName] = b
	}
	archivedSet := make(map[string]bool, len(policy.Status.ArchivedDiagnoses))
	for _, a := range policy.Status.ArchivedDiagnoses {
		archivedSet[a.PodName+":"+a.JobID] = true
	}

	seenPods := make(map[string]bool, len(pods.Items))
	var nextActive []fleetv1alpha1.ActiveProbeBinding
	nextArchived := append([]fleetv1alpha1.ArchivedDiagnosis(nil), policy.Status.ArchivedDiagnoses...)

	sockRoot := r.SocketBaseDir
	if sockRoot == "" {
		sockRoot = "/var/run/etrace/jobs"
	}
	tier := policy.Spec.ClusterTier
	if tier == "" {
		tier = "medium"
	}

	for i := range pods.Items {
		pod := &pods.Items[i]
		seenPods[pod.Name] = true
		jobID := jobIDForPod(pod)

		switch pod.Status.Phase {
		case corev1.PodRunning:
			if pod.Spec.NodeName == "" {
				continue
			}
			pid, err := r.resolveTargetPID(ctx, pod)
			if err != nil || pid == 0 {
				continue
			}
			agentURL, err := r.agentURL(ctx, policy.Namespace, pod.Spec.NodeName)
			if err != nil {
				return ctrl.Result{RequeueAfter: 5 * time.Second}, err
			}
			sdkSock := ""
			if pod.Annotations[webhook.AnnotationInjected] == "true" {
				sdkSock = path.Join(sockRoot, jobID, "events.sock")
			}
			bindReq := SessionBindRequest{
				ClusterTier:     tier,
				TargetPID:       pid,
				LinuxEvents:     true,
				Adaptive:        true,
				AutoFollowups:   policy.Spec.AutoFollowups,
				AllowedProbes:   policy.Spec.AllowedProbes,
				SDKSocket:       sdkSock,
				EventsPerSecond: uint32(max(int32(0), policy.Spec.EventsPerSecond)),
				TriggerWaitNs:   uint64(max(int64(0), policy.Spec.TriggerWaitNs)),
				TriggerP99Ns:    uint64(max(int64(0), policy.Spec.TriggerP99Ns)),
				TriggerStepNs:   uint64(max(int64(0), policy.Spec.TriggerStepNs)),
				TriggerTtftNs:   uint64(max(int64(0), policy.Spec.TriggerTtftNs)),
				TriggerTpotNs:   uint64(max(int64(0), policy.Spec.TriggerTpotNs)),
			}
			if err := bindAgentSession(ctx, r.HTTPClient, agentURL, r.ControlToken, jobID, bindReq); err != nil {
				return ctrl.Result{RequeueAfter: 5 * time.Second}, err
			}
			boundAt := metav1.Now()
			if prev, ok := prevByPod[pod.Name]; ok && prev.TargetPID == int32(pid) && prev.JobID == jobID {
				boundAt = prev.BoundAt
			}
			nextActive = append(nextActive, fleetv1alpha1.ActiveProbeBinding{
				PodName:   pod.Name,
				NodeName:  pod.Spec.NodeName,
				JobID:     jobID,
				TargetPID: int32(pid),
				BoundAt:   boundAt,
			})

		case corev1.PodSucceeded, corev1.PodFailed:
			nodeName := pod.Spec.NodeName
			if prev, ok := prevByPod[pod.Name]; ok && nodeName == "" {
				nodeName = prev.NodeName
			}
			if nodeName != "" {
				if agentURL, err := r.agentURL(ctx, policy.Namespace, nodeName); err == nil {
					if err := unbindAgentSession(ctx, r.HTTPClient, agentURL, r.ControlToken, jobID); err != nil {
						return ctrl.Result{RequeueAfter: 5 * time.Second}, err
					}
				}
			}
			archKey := pod.Name + ":" + jobID
			if policy.Spec.ArchiveOnTerminal && r.QueryBaseURL != "" && !archivedSet[archKey] {
				endTime := time.Now()
				startTime := endTime.Add(-15 * time.Minute)
				if !pod.CreationTimestamp.IsZero() {
					startTime = pod.CreationTimestamp.Time
				}
				diagID, snapJSON, err := archiveTerminalDiagnosis(
					ctx, r.HTTPClient, r.QueryBaseURL, r.QueryToken, jobID,
					startTime.UnixNano(), endTime.UnixNano(),
				)
				if err != nil {
					return ctrl.Result{RequeueAfter: 5 * time.Second}, err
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
				if err := r.Client.Create(ctx, &snapCM); err != nil && !apierrors.IsAlreadyExists(err) {
					return ctrl.Result{}, err
				}
				archivedSet[archKey] = true
				nextArchived = append(nextArchived, fleetv1alpha1.ArchivedDiagnosis{
					PodName:           pod.Name,
					JobID:             jobID,
					PodPhase:          string(pod.Status.Phase),
					DiagnosisID:       diagID,
					SnapshotConfigMap: cmName,
					ArchivedAt:        metav1.Now(),
				})
			}
		}
	}

	// Unbind any previously bound pods that were deleted from the namespace.
	for podName, prev := range prevByPod {
		if !seenPods[podName] && prev.NodeName != "" {
			if agentURL, err := r.agentURL(ctx, policy.Namespace, prev.NodeName); err == nil {
				_ = unbindAgentSession(ctx, r.HTTPClient, agentURL, r.ControlToken, prev.JobID)
			}
		}
	}

	policy.Status.ActiveBindings = nextActive
	policy.Status.ArchivedDiagnoses = nextArchived
	if err := r.Client.Status().Update(ctx, &policy); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *CausalityPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&fleetv1alpha1.CausalityPolicy{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
			var list fleetv1alpha1.CausalityPolicyList
			if err := r.Client.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
				return nil
			}
			reqs := make([]reconcile.Request, 0, len(list.Items))
			for i := range list.Items {
				reqs = append(reqs, reconcile.Request{
					NamespacedName: types.NamespacedName{
						Namespace: list.Items[i].Namespace,
						Name:      list.Items[i].Name,
					},
				})
			}
			return reqs
		})).
		Complete(r)
}
