package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"

	fleetv1alpha1 "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

type ETraceClusterReconciler struct {
	Client          client.Client
	HTTPClient      *http.Client
	ControlToken    string
	ControlPort     int
	ReleasePrefix   string
	Namespace       string
	AgentURLForNode func(nodeName string) string
}

func (r *ETraceClusterReconciler) prefix(c *fleetv1alpha1.ETraceCluster) string {
	if r.ReleasePrefix != "" {
		return r.ReleasePrefix
	}
	return c.Name
}

func (r *ETraceClusterReconciler) imageFor(c *fleetv1alpha1.ETraceCluster, ver string) string {
	return fmt.Sprintf("%s:%s", strings.TrimRight(c.Spec.ImageRepository, ":"), ver)
}

func (r *ETraceClusterReconciler) agentURLs(ctx context.Context, ns string) ([]string, error) {
	var pods corev1.PodList
	if err := r.Client.List(ctx, &pods, client.InNamespace(ns), client.MatchingLabels{
		"app.kubernetes.io/component": "agent",
	}); err != nil {
		return nil, err
	}
	port := r.ControlPort
	if port <= 0 {
		port = 9435
	}
	var urls []string
	nodes := map[string]bool{}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Status.Phase != corev1.PodRunning || !p.DeletionTimestamp.IsZero() || p.Spec.NodeName == "" {
			continue
		}
		if nodes[p.Spec.NodeName] {
			return nil, fmt.Errorf("multiple running Agents on a node")
		}
		nodes[p.Spec.NodeName] = true
		if r.AgentURLForNode != nil {
			if u := r.AgentURLForNode(p.Spec.NodeName); u != "" {
				urls = append(urls, u)
				continue
			}
		}
		if net.ParseIP(p.Status.PodIP) != nil {
			urls = append(urls, "https://"+net.JoinHostPort(p.Status.PodIP, strconv.Itoa(port)))
		}
	}
	return urls, nil
}

func (r *ETraceClusterReconciler) checkLeasesHealthy(ctx context.Context, ns string) error {
	var leases coordinationv1.LeaseList
	if err := r.Client.List(ctx, &leases, client.InNamespace(ns)); err != nil {
		return err
	}
	now := time.Now()
	for i := range leases.Items {
		l := &leases.Items[i]
		if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity == "" || l.Spec.RenewTime == nil {
			continue
		}
		ttl := 30 * time.Second
		if l.Spec.LeaseDurationSeconds != nil && *l.Spec.LeaseDurationSeconds > 0 {
			ttl = time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second
		}
		// Flag an unhealthy stalled lease if renew time is older than 3x TTL.
		if now.Sub(l.Spec.RenewTime.Time) > 3*ttl {
			return fmt.Errorf("lease %s/%s expired (last renewed %s)", ns, l.Name, l.Spec.RenewTime.Time.Format(time.RFC3339))
		}
	}
	return nil
}

func statefulSetReadyAtImage(sts *appsv1.StatefulSet, image string) bool {
	if len(sts.Spec.Template.Spec.Containers) == 0 || sts.Spec.Template.Spec.Containers[0].Image != image {
		return false
	}
	want := int32(1)
	if sts.Spec.Replicas != nil {
		want = *sts.Spec.Replicas
	}
	return sts.Status.ObservedGeneration >= sts.Generation && sts.Status.ReadyReplicas >= want && sts.Status.UpdatedReplicas >= want
}

func deploymentReadyAtImage(dep *appsv1.Deployment, image string) bool {
	if len(dep.Spec.Template.Spec.Containers) == 0 || dep.Spec.Template.Spec.Containers[0].Image != image {
		return false
	}
	want := int32(1)
	if dep.Spec.Replicas != nil {
		want = *dep.Spec.Replicas
	}
	return dep.Status.ObservedGeneration >= dep.Generation && dep.Status.UpdatedReplicas >= want && dep.Status.AvailableReplicas >= want
}

func daemonSetReadyAtImage(ds *appsv1.DaemonSet, image string) bool {
	if len(ds.Spec.Template.Spec.Containers) == 0 || ds.Spec.Template.Spec.Containers[0].Image != image {
		return false
	}
	return ds.Status.ObservedGeneration >= ds.Generation && ds.Status.DesiredNumberScheduled > 0 && ds.Status.NumberReady >= ds.Status.DesiredNumberScheduled && ds.Status.NumberUnavailable == 0 && ds.Status.UpdatedNumberScheduled >= ds.Status.DesiredNumberScheduled
}

func (r *ETraceClusterReconciler) updateStatus(ctx context.Context, c *fleetv1alpha1.ETraceCluster, phase fleetv1alpha1.ClusterPhase, msg string) error {
	if c.Status.Phase == phase && c.Status.Message == msg {
		var persisted fleetv1alpha1.ETraceCluster
		if err := r.Client.Get(ctx, client.ObjectKeyFromObject(c), &persisted); err != nil {
			return err
		}
		if reflect.DeepEqual(c.Status, persisted.Status) {
			return nil
		}
	}
	c.Status.Phase = phase
	c.Status.Message = msg
	return r.Client.Status().Update(ctx, c)
}

func (r *ETraceClusterReconciler) reconcileRollback(ctx context.Context, c *fleetv1alpha1.ETraceCluster) (ctrl.Result, error) {
	targetVer := c.Spec.Rollback.TargetVersion
	targetImg := r.imageFor(c, targetVer)
	c.Status.TargetVersion = targetVer
	pfx := r.prefix(c)

	urls, err := r.agentURLs(ctx, c.Namespace)
	if err != nil {
		return ctrl.Result{}, err
	}

	var ds appsv1.DaemonSet
	if err := r.Client.Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: pfx + "-agent"}, &ds); err != nil {
		return ctrl.Result{}, err
	}
	if len(urls) == 0 || int(ds.Status.DesiredNumberScheduled) != len(urls) {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, r.updateStatus(ctx, c, c.Status.Phase, "rollback blocked, incomplete Agent inventory")
	}
	if c.Status.Phase != fleetv1alpha1.ClusterPhaseDrainingQueues &&
		c.Status.Phase != fleetv1alpha1.ClusterPhaseScalingDownWorker &&
		c.Status.Phase != fleetv1alpha1.ClusterPhaseRollingBackWorkloads {
		for _, u := range urls {
			if err := setAgentCAIFrozen(ctx, r.HTTPClient, u, r.ControlToken, true); err != nil {
				return ctrl.Result{}, errors.Join(err, r.updateStatus(ctx, c, fleetv1alpha1.ClusterPhaseDisablingAdaptiveCapture, "failed to freeze an Agent"))
			}
		}
		now := metav1.Now()
		c.Status.DrainStartedAt = &now
		if err := r.updateStatus(ctx, c, fleetv1alpha1.ClusterPhaseDrainingQueues, "CAI adaptive capture frozen; draining agent spools"); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	// Step 2: Wait for agent spools to drain (bounded by DrainTimeoutSeconds).
	if c.Status.Phase == fleetv1alpha1.ClusterPhaseDrainingQueues {
		var totalSpool uint64
		for _, u := range urls {
			st, err := fetchAgentStatus(ctx, r.HTTPClient, u, r.ControlToken)
			if err != nil {
				return ctrl.Result{RequeueAfter: 2 * time.Second}, err
			}
			if !st.AdaptiveFrozen {
				if err := setAgentCAIFrozen(ctx, r.HTTPClient, u, r.ControlToken, true); err != nil {
					return ctrl.Result{}, err
				}
				return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
			}
			totalSpool += st.SpoolBytes
		}
		timeout := 60 * time.Second
		if c.Spec.Rollback.DrainTimeoutSeconds > 0 {
			timeout = time.Duration(c.Spec.Rollback.DrainTimeoutSeconds) * time.Second
		}
		timedOut := c.Status.DrainStartedAt != nil && time.Since(c.Status.DrainStartedAt.Time) >= timeout
		if totalSpool > 0 && timedOut {
			return ctrl.Result{RequeueAfter: 5 * time.Second}, r.updateStatus(ctx, c, fleetv1alpha1.ClusterPhaseDrainingQueues, "spool drain deadline exceeded, rollback blocked")
		}
		if totalSpool > 0 {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, r.updateStatus(ctx, c, fleetv1alpha1.ClusterPhaseDrainingQueues,
				fmt.Sprintf("waiting for %d bytes in agent spools to drain", totalSpool))
		}
		if err := r.updateStatus(ctx, c, fleetv1alpha1.ClusterPhaseScalingDownWorker, "queues drained; scaling graph-worker to single replica"); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Step 3: Scale graph-worker down to 1 replica per reliability.md rollback procedure.
	var sts appsv1.StatefulSet
	if err := r.Client.Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: pfx + "-graph-worker"}, &sts); err != nil {
		return ctrl.Result{}, err
	}
	if c.Status.Phase == fleetv1alpha1.ClusterPhaseScalingDownWorker {
		one := int32(1)
		if sts.Spec.Replicas == nil || *sts.Spec.Replicas != 1 {
			sts.Spec.Replicas = &one
			if err := r.Client.Update(ctx, &sts); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		if sts.Status.Replicas > 1 {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		if err := r.updateStatus(ctx, c, fleetv1alpha1.ClusterPhaseRollingBackWorkloads, "rolling workloads back to "+targetVer); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Step 4: Roll agent, query, collector, and graph-worker images back to targetImg.
	if len(ds.Spec.Template.Spec.Containers) > 0 && ds.Spec.Template.Spec.Containers[0].Image != targetImg {
		ds.Spec.Template.Spec.Containers[0].Image = targetImg
		if err := r.Client.Update(ctx, &ds); err != nil {
			return ctrl.Result{}, err
		}
	}
	for _, depName := range []string{pfx + "-query", pfx + "-collector"} {
		var dep appsv1.Deployment
		if err := r.Client.Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: depName}, &dep); err != nil {
			return ctrl.Result{}, err
		}
		if len(dep.Spec.Template.Spec.Containers) > 0 && dep.Spec.Template.Spec.Containers[0].Image != targetImg {
			dep.Spec.Template.Spec.Containers[0].Image = targetImg
			if err := r.Client.Update(ctx, &dep); err != nil {
				return ctrl.Result{}, err
			}
		}
		if !deploymentReadyAtImage(&dep, targetImg) {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
	}
	if len(sts.Spec.Template.Spec.Containers) > 0 && sts.Spec.Template.Spec.Containers[0].Image != targetImg {
		sts.Spec.Template.Spec.Containers[0].Image = targetImg
		if err := r.Client.Update(ctx, &sts); err != nil {
			return ctrl.Result{}, err
		}
	}

	if !daemonSetReadyAtImage(&ds, targetImg) || !statefulSetReadyAtImage(&sts, targetImg) {
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}
	for _, u := range urls {
		if err := setAgentCAIFrozen(ctx, r.HTTPClient, u, r.ControlToken, false); err != nil {
			return ctrl.Result{}, err
		}
	}
	c.Status.CurrentVersion = targetVer
	c.Status.DrainStartedAt = nil
	c.Status.CanaryStepIndex = 0
	if err := r.updateStatus(ctx, c, fleetv1alpha1.ClusterPhaseReady, "rolled back to "+targetVer); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *ETraceClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var cluster fleetv1alpha1.ETraceCluster
	if err := r.Client.Get(ctx, req.NamespacedName, &cluster); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if r.Namespace != "" && cluster.Namespace != r.Namespace {
		return ctrl.Result{}, nil
	}
	if cluster.Spec.Rollback.TargetVersion != "" {
		if cluster.Spec.Rollback.TargetVersion == cluster.Status.CurrentVersion && cluster.Status.Phase == fleetv1alpha1.ClusterPhaseReady {
			return ctrl.Result{}, nil
		}
		if busy, err := r.previousMigrationActive(ctx, &cluster); err != nil {
			return ctrl.Result{}, err
		} else if busy {
			return ctrl.Result{RequeueAfter: 3 * time.Second}, r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseMigratingSchema, "rollback waiting for migration to terminate")
		}
		return r.reconcileRollback(ctx, &cluster)
	}

	if cluster.Spec.Version == "" || cluster.Spec.ImageRepository == "" {
		return ctrl.Result{}, r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseFailed, "missing target image")
	}
	if cluster.Spec.Version == cluster.Status.CurrentVersion {
		if cluster.Status.Phase == fleetv1alpha1.ClusterPhaseReady {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseFailed, "interrupted rollout, set rollback.targetVersion to reconcile all workloads")
	}

	targetVer := cluster.Spec.Version
	targetImg := r.imageFor(&cluster, targetVer)
	cluster.Status.TargetVersion = targetVer
	pfx := r.prefix(&cluster)

	if done, result, err := r.migrate(ctx, &cluster, targetImg); !done || err != nil {
		return result, err
	}

	// Step 2: Roll Graph Worker StatefulSet after verifying Lease health.
	if err := r.checkLeasesHealthy(ctx, cluster.Namespace); err != nil {
		return ctrl.Result{}, errors.Join(err, r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseRollingGraphWorker, "graph-worker Lease check failed"))
	}
	var sts appsv1.StatefulSet
	if err := r.Client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: pfx + "-graph-worker"}, &sts); err != nil {
		return ctrl.Result{}, err
	}
	if cluster.Spec.GraphWorkerReplicas > 1 || (sts.Spec.Replicas != nil && *sts.Spec.Replicas > 1) {
		var cm corev1.ConfigMap
		if err := r.Client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: pfx + "-graph-worker"}, &cm); err != nil {
			return ctrl.Result{}, err
		}
		var cfg struct {
			Lease struct {
				K8sEnabled bool `json:"k8s_enabled"`
			}
		}
		if err := yaml.Unmarshal([]byte(cm.Data["graph-worker.yaml"]), &cfg); err != nil || !cfg.Lease.K8sEnabled {
			return ctrl.Result{}, r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseFailed, "multi-replica graph-worker requires a Kubernetes Lease")
		}
	}
	if len(sts.Spec.Template.Spec.Containers) > 0 && sts.Spec.Template.Spec.Containers[0].Image != targetImg {
		sts.Spec.Template.Spec.Containers[0].Image = targetImg
		if cluster.Spec.GraphWorkerReplicas > 0 {
			reps := cluster.Spec.GraphWorkerReplicas
			sts.Spec.Replicas = &reps
		}
		if err := r.Client.Update(ctx, &sts); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseRollingGraphWorker, "rolling graph-worker to "+targetVer); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 3 * time.Second}, nil
	}
	if !statefulSetReadyAtImage(&sts, targetImg) {
		return ctrl.Result{RequeueAfter: 3 * time.Second}, r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseRollingGraphWorker, "waiting for graph-worker replicas ready")
	}

	// Step 3: Roll Collector and Query Deployments.
	var collectorDep, queryDep appsv1.Deployment
	if err := r.Client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: pfx + "-collector"}, &collectorDep); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.Client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: pfx + "-query"}, &queryDep); err != nil {
		return ctrl.Result{}, err
	}
	controlUpdated := false
	for _, dep := range []*appsv1.Deployment{&collectorDep, &queryDep} {
		if len(dep.Spec.Template.Spec.Containers) > 0 && dep.Spec.Template.Spec.Containers[0].Image != targetImg {
			dep.Spec.Template.Spec.Containers[0].Image = targetImg
			if err := r.Client.Update(ctx, dep); err != nil {
				return ctrl.Result{}, err
			}
			controlUpdated = true
		}
	}
	if controlUpdated || !deploymentReadyAtImage(&collectorDep, targetImg) || !deploymentReadyAtImage(&queryDep, targetImg) {
		if err := r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseRollingControlPlane, "rolling collector and query to "+targetVer); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 3 * time.Second}, nil
	}

	// Step 4: Staged Canary Rollout of Agent DaemonSet.
	steps := cluster.Spec.AgentCanarySteps
	if len(steps) == 0 {
		steps = []string{"10%", "50%", "100%"}
	}
	var ds appsv1.DaemonSet
	if err := r.Client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: pfx + "-agent"}, &ds); err != nil {
		return ctrl.Result{}, err
	}

	idx := cluster.Status.CanaryStepIndex
	if idx < 0 || idx >= len(steps) {
		return ctrl.Result{}, r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseFailed, "canary steps changed during rollout, restore the rollout policy")
	}
	stepVal := intstr.FromString(steps[idx])
	if ds.Spec.UpdateStrategy.RollingUpdate == nil {
		ds.Spec.UpdateStrategy.Type = appsv1.RollingUpdateDaemonSetStrategyType
		ds.Spec.UpdateStrategy.RollingUpdate = &appsv1.RollingUpdateDaemonSet{}
	}
	needUpdate := false
	if len(ds.Spec.Template.Spec.Containers) > 0 && ds.Spec.Template.Spec.Containers[0].Image != targetImg {
		ds.Spec.Template.Spec.Containers[0].Image = targetImg
		needUpdate = true
	}
	if ds.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable == nil ||
		ds.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable.String() != stepVal.String() {
		ds.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable = &stepVal
		needUpdate = true
	}
	if needUpdate {
		if err := r.Client.Update(ctx, &ds); err != nil {
			return ctrl.Result{}, err
		}
	}
	if !daemonSetReadyAtImage(&ds, targetImg) {
		return ctrl.Result{RequeueAfter: 3 * time.Second}, r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseCanaryAgent,
			fmt.Sprintf("waiting for agent canary step %d/%d (%s)", idx+1, len(steps), steps[idx]))
	}
	cluster.Status.CanaryStepIndex = idx + 1
	if cluster.Status.CanaryStepIndex < len(steps) {
		if err := r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseCanaryAgent,
			fmt.Sprintf("completed agent canary step %d/%d (%s)", idx+1, len(steps), steps[idx])); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 1 * time.Second}, nil
	}

	cluster.Status.CurrentVersion = targetVer
	cluster.Status.CanaryStepIndex = 0
	if err := r.updateStatus(ctx, &cluster, fleetv1alpha1.ClusterPhaseReady, "upgraded to "+targetVer); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *ETraceClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&fleetv1alpha1.ETraceCluster{}).
		Owns(&batchv1.Job{}).
		Complete(r)
}
