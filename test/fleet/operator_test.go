package fleet_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	fleetv1alpha1 "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/controller"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/webhook"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		corev1.AddToScheme,
		appsv1.AddToScheme,
		batchv1.AddToScheme,
		coordinationv1.AddToScheme,
		fleetv1alpha1.AddToScheme,
	} {
		if err := add(s); err != nil {
			t.Fatalf("register scheme: %v", err)
		}
	}
	return s
}

func envMap(envs []corev1.EnvVar) map[string]string {
	out := make(map[string]string, len(envs))
	for _, e := range envs {
		out[e.Name] = e.Value
	}
	return out
}

func TestWebhookInjectsPyTorchJobAndIncrementsEpochOnRestart(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	inst := &fleetv1alpha1.ETraceInstrumentation{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "ai-train"},
		Spec: fleetv1alpha1.ETraceInstrumentationSpec{
			SDKImage:           "ghcr.io/rainyzhou2/etrace-sdk:0.2.0",
			DefaultCudaVersion: "12.8",
			HostSocketBaseDir:  "/var/run/etrace/jobs",
			ClockErrorNs:       500000,
		},
	}
	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(inst).Build()

	mutator := &webhook.PodMutator{
		Client:            cli,
		DefaultSDKImage:   "ghcr.io/rainyzhou2/etrace-sdk:0.2.0",
		DefaultCudaVer:    "12.8",
		DefaultSocketRoot: "/var/run/etrace/jobs",
	}

	uid := int64(1000)
	makeWorkerPod := func(name string, podUID types.UID) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "ai-train",
				UID:       podUID,
				Annotations: map[string]string{
					webhook.AnnotationInstrument:  "nccl,cupti,otel",
					webhook.AnnotationCudaVersion: "13.0",
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "kubeflow.org/v1",
						Kind:       "PyTorchJob",
						Name:       "llama3-pretrain",
						UID:        "job-uid-9876543210",
					},
				},
			},
			Spec: corev1.PodSpec{
				SecurityContext: &corev1.PodSecurityContext{RunAsUser: &uid},
				Containers: []corev1.Container{
					{
						Name:  "pytorch",
						Image: "nvcr.io/nvidia/pytorch:26.01-py3",
					},
				},
			},
		}
	}

	// 1. Initial workers w0 and w1 start concurrently -> share epoch "1" and same ETRACE_JOB_ID.
	w0 := makeWorkerPod("llama3-pretrain-worker-0", "pod-uid-w0-a")
	if err := mutator.MutatePod(ctx, w0); err != nil {
		t.Fatalf("mutate w0: %v", err)
	}
	w1 := makeWorkerPod("llama3-pretrain-worker-1", "pod-uid-w1-a")
	if err := mutator.MutatePod(ctx, w1); err != nil {
		t.Fatalf("mutate w1: %v", err)
	}

	env0 := envMap(w0.Spec.Containers[0].Env)
	env1 := envMap(w1.Spec.Containers[0].Env)
	jobID := env0["ETRACE_JOB_ID"]
	if jobID == "" || env1["ETRACE_JOB_ID"] != jobID {
		t.Fatalf("expected deterministic shared ETRACE_JOB_ID, got %q vs %q", jobID, env1["ETRACE_JOB_ID"])
	}
	if env0["ETRACE_MEMBERSHIP_EPOCH"] != "1" || env1["ETRACE_MEMBERSHIP_EPOCH"] != "1" {
		t.Fatalf("expected initial epoch 1 for both ranks, got %q and %q",
			env0["ETRACE_MEMBERSHIP_EPOCH"], env1["ETRACE_MEMBERSHIP_EPOCH"])
	}
	if !strings.HasPrefix(env0["ETRACE_FACT_SOCKET"], "/var/run/etrace/jobs/"+jobID+"/") {
		t.Fatalf("unexpected ETRACE_FACT_SOCKET: %q", env0["ETRACE_FACT_SOCKET"])
	}
	if env0["NCCL_PROFILER_PLUGIN"] == "" || env0["CUDA_INJECTION64_PATH"] == "" {
		t.Fatalf("missing NCCL_PROFILER_PLUGIN or CUDA_INJECTION64_PATH in %v", env0)
	}
	if env0["OTEL_PYTHON_CONTEXT"] != "etrace_contextvars_context" {
		t.Fatalf("missing OTEL_PYTHON_CONTEXT: %v", env0)
	}
	if env0["ETRACE_CLOCK_ERROR_NS"] != "500000" {
		t.Fatalf("expected ETRACE_CLOCK_ERROR_NS=500000, got %q", env0["ETRACE_CLOCK_ERROR_NS"])
	}

	hasSDKInit := false
	for _, ic := range w0.Spec.InitContainers {
		if ic.Name == "etrace-sdk-init" {
			hasSDKInit = true
			joined := strings.Join(append(ic.Command, ic.Args...), " ")
			if !strings.Contains(joined, "13.0") {
				t.Fatalf("expected CUDA 13.0 SDK path in initContainer, got: %s", joined)
			}
			if ic.SecurityContext == nil || ic.SecurityContext.RunAsUser == nil || *ic.SecurityContext.RunAsUser != 1000 || strings.Contains(joined, "chown") || len(ic.VolumeMounts) != 1 {
				t.Fatal("SDK init must run as UID 1000 without access to the host socket directory")
			}
		}
	}
	if !hasSDKInit {
		t.Fatalf("expected etrace-sdk-init initContainer to be injected")
	}

	// Verify job-scoped token Secret was automatically created!
	secName := w0.Annotations[webhook.AnnotationScopedSecretName]
	if secName == "" {
		t.Fatalf("expected %s annotation on mutated pod", webhook.AnnotationScopedSecretName)
	}
	var tokSec corev1.Secret
	if err := cli.Get(ctx, types.NamespacedName{Namespace: "ai-train", Name: secName}, &tokSec); err != nil {
		t.Fatalf("fetch scoped token Secret %s: %v", secName, err)
	}
	if len(tokSec.Data["read-only-token"]) == 0 || len(tokSec.Data["read-write-token"]) == 0 {
		t.Fatal("scoped token Secret missing tokens")
	}
	policy := string(tokSec.Data["scoped-tokens.yaml"])
	if string(tokSec.Data["tenant"]) != "default" || strings.Count(policy, "jobs: [\""+jobID+"\"]") != 2 ||
		strings.Contains(policy, "authorized_jobs") || strings.Count(policy, "tenant: \"default\"") != 2 {
		t.Fatal("missing tenant or scoped jobs in generated policy")
	}

	// 2. Elastic restart: worker-0 crashes and is recreated with a new Pod UID -> epoch MUST advance to "2"!
	w0Restarted := makeWorkerPod("llama3-pretrain-worker-0", "pod-uid-w0-b")
	if err := mutator.MutatePod(ctx, w0Restarted); err != nil {
		t.Fatalf("mutate restarted w0: %v", err)
	}
	envRestarted := envMap(w0Restarted.Spec.Containers[0].Env)
	if envRestarted["ETRACE_JOB_ID"] != jobID {
		t.Fatalf("restarted pod changed jobID: %q != %q", envRestarted["ETRACE_JOB_ID"], jobID)
	}
	if envRestarted["ETRACE_MEMBERSHIP_EPOCH"] != "2" {
		t.Fatalf("expected monotonically incremented ETRACE_MEMBERSHIP_EPOCH=2 after worker replacement, got %q",
			envRestarted["ETRACE_MEMBERSHIP_EPOCH"])
	}
}

func TestCausalityPolicyBindsRunningPodAndArchivesOnCompletion(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)

	var mu sync.Mutex
	boundSessions := map[string]map[string]interface{}{}
	unboundJobs := []string{}

	agentSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer ctrl-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/api/v1/control/sessions/") {
			jobID := strings.TrimPrefix(r.URL.Path, "/api/v1/control/sessions/")
			var body map[string]interface{}
			_ = json.NewDecoder(r.Body).Decode(&body)
			boundSessions[jobID] = body
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"bound": true, "job_id": jobID, "target_pid": body["target_pid"], "binding_id": body["binding_id"]})
			return
		}
		if r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v1/control/sessions/") {
			jobID := strings.TrimPrefix(r.URL.Path, "/api/v1/control/sessions/")
			delete(boundSessions, jobID)
			unboundJobs = append(unboundJobs, jobID)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"unbound":true}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer agentSrv.Close()

	var queryToken string
	querySrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+queryToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/targets" {
			_, _ = w.Write([]byte(`{"targets":[{"host":"gpu-node-a","event":{"source_instance":"test","sequence":"1"}}]}`))
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/api/v1/diagnoses" {
			var cmd map[string]any
			if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil || cmd["target"] == nil {
				w.WriteHeader(400)
				return
			}
			if r.Header.Get("Idempotency-Key") == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"diagnosis_id":"diag-final-001","status":"COMPLETE"}`))
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/diagnoses/diag-final-001" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"diagnosis_id":"diag-final-001","status":"COMPLETE","graph_revision":2}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer querySrv.Close()

	policy := &fleetv1alpha1.CausalityPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-probes", Namespace: "ai-train"},
		Spec: fleetv1alpha1.CausalityPolicySpec{
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{"workload": "llm-train"},
			},
			ClusterTier:       "medium",
			AllowedProbes:     []string{"sched_detail", "cgroup_quota", "nvidia_driver", "gpu_uvm"},
			AutoFollowups:     true,
			TriggerStepNs:     200_000_000,
			TriggerTtftNs:     100_000_000,
			ArchiveOnTerminal: true,
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trainer-0",
			Namespace: "ai-train",
			UID:       "pod-uid-trainer-0",
			Labels:    map[string]string{"workload": "llm-train"},
			Annotations: map[string]string{
				webhook.AnnotationJobID: "pytorchjob-llama3-1",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-a",
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "pytorch", ContainerID: "containerd://abcdef123456"},
			},
		},
	}

	cli := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&fleetv1alpha1.CausalityPolicy{}).
		WithObjects(policy, pod).
		Build()

	podCopy := pod.DeepCopy()
	podCopy.Annotations[webhook.AnnotationInstrument] = "otel"
	if err := (&webhook.PodMutator{Client: cli}).MutatePod(ctx, podCopy); err != nil {
		t.Fatal(err)
	}
	jobID := podCopy.Annotations[webhook.AnnotationJobID]
	pod.Annotations[webhook.AnnotationJobID] = jobID
	if err := cli.Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	var tokenErr error
	queryToken, tokenErr = webhook.JobWriter(ctx, cli, pod.Namespace, "default", jobID)
	if tokenErr != nil {
		t.Fatal(tokenErr)
	}
	rec := &controller.CausalityPolicyReconciler{
		Client:          cli,
		HTTPClient:      agentSrv.Client(),
		ControlToken:    "ctrl-secret",
		QueryClient:     querySrv.Client(),
		QueryBaseURL:    querySrv.URL,
		AgentURLForNode: func(string) string { return agentSrv.URL },
		ResolvePID: func(_ context.Context, node, _, cid string) (uint32, error) {
			if node == "gpu-node-a" && strings.Contains(cid, "abcdef123456") {
				return 54321, nil
			}
			return 0, nil
		},
	}

	// 1. Reconcile Running Pod -> binds target_pid=54321 on gpu-node-a's etrace-agent!
	if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai-train", Name: "llm-probes"}}); err != nil {
		t.Fatalf("reconcile running pod: %v", err)
	}
	mu.Lock()
	sess, ok := boundSessions[jobID]
	mu.Unlock()
	if !ok {
		t.Fatalf("expected session to be bound on agent")
	}
	if sess["cluster_tier"] != "medium" {
		t.Fatalf("explicit policy tier was lost: %v", sess["cluster_tier"])
	}
	if uint32(sess["target_pid"].(float64)) != 54321 {
		t.Fatalf("expected target_pid=54321, got %v", sess["target_pid"])
	}

	var updated fleetv1alpha1.CausalityPolicy
	if err := cli.Get(ctx, types.NamespacedName{Namespace: "ai-train", Name: "llm-probes"}, &updated); err != nil {
		t.Fatalf("get policy: %v", err)
	}
	if len(updated.Status.ActiveBindings) != 1 || updated.Status.ActiveBindings[0].TargetPID != 54321 {
		t.Fatalf("unexpected ActiveBindings: %+v", updated.Status.ActiveBindings)
	}

	updated.Spec.ClusterTier = ""
	if err := cli.Update(ctx, &updated); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai-train", Name: "llm-probes"}}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	tier := boundSessions[jobID]["cluster_tier"]
	mu.Unlock()
	if tier != "" {
		t.Fatalf("expected Agent tier inheritance, got %v", tier)
	}

	// 2. Pod finishes (Succeeded) -> unbinds probes on etrace-agent AND archives diagnosis snapshot!
	var currentPod corev1.Pod
	_ = cli.Get(ctx, types.NamespacedName{Namespace: "ai-train", Name: "trainer-0"}, &currentPod)
	currentPod.Status.Phase = corev1.PodSucceeded
	currentPod.Status.ContainerStatuses[0].State.Terminated = &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(time.Now().Add(-time.Second))}
	if err := cli.Status().Update(ctx, &currentPod); err != nil {
		t.Fatalf("update pod phase: %v", err)
	}

	if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai-train", Name: "llm-probes"}}); err != nil {
		t.Fatalf("reconcile succeeded pod: %v", err)
	}

	mu.Lock()
	unbounds := append([]string(nil), unboundJobs...)
	mu.Unlock()
	if len(unbounds) != 1 || unbounds[0] != jobID {
		t.Fatalf("expected session pytorchjob-llama3-1 to be unbound, got %v", unbounds)
	}

	_ = cli.Get(ctx, types.NamespacedName{Namespace: "ai-train", Name: "llm-probes"}, &updated)
	if len(updated.Status.ActiveBindings) != 0 {
		t.Fatalf("expected ActiveBindings to be cleared, got %+v", updated.Status.ActiveBindings)
	}
	if len(updated.Status.ArchivedDiagnoses) != 1 || updated.Status.ArchivedDiagnoses[0].DiagnosisID != "diag-final-001" {
		t.Fatalf("expected ArchivedDiagnoses with diag-final-001, got %+v", updated.Status.ArchivedDiagnoses)
	}
	var snapCM corev1.ConfigMap
	if err := cli.Get(ctx, types.NamespacedName{
		Namespace: "ai-train",
		Name:      updated.Status.ArchivedDiagnoses[0].SnapshotConfigMap,
	}, &snapCM); err != nil {
		t.Fatalf("expected archived snapshot ConfigMap to exist: %v", err)
	}
	if !strings.Contains(snapCM.Data["diagnosis.json"], "diag-final-001") {
		t.Fatalf("unexpected snapshot data: %v", snapCM.Data)
	}
}

func TestETraceClusterUpgradeAndSafeRollbackStateMachines(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)

	var mu sync.Mutex
	agentFrozen := false
	agentSpoolBytes := uint64(8192)
	agentSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/control/cai":
			var req struct {
				Frozen bool `json:"adaptive_frozen"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			agentFrozen = req.Frozen
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]bool{"adaptive_frozen": agentFrozen})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/control/status":
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"adaptive_frozen": agentFrozen,
				"spool_bytes":     agentSpoolBytes,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer agentSrv.Close()

	reps2 := int32(2)
	reps3 := int32(3)
	maxUnavail := intstr.FromString("10%")
	nowMicro := metav1.NowMicro()
	holder := "etrace-graph-worker-0"
	leaseDur := int32(30)

	workerSts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "etrace-graph-worker", Namespace: "etrace"},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &reps2,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "graph-worker", Image: "ghcr.io/rainyzhou2/etrace:0.1.0"}},
				},
			},
		},
		Status: appsv1.StatefulSetStatus{Replicas: 2, ReadyReplicas: 2, UpdatedReplicas: 2},
	}
	collectorDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "etrace-collector", Namespace: "etrace"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &reps3,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "collector", Image: "ghcr.io/rainyzhou2/etrace:0.1.0"}},
				},
			},
		},
		Status: appsv1.DeploymentStatus{Replicas: 3, ReadyReplicas: 3, UpdatedReplicas: 3, AvailableReplicas: 3},
	}
	queryDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "etrace-query", Namespace: "etrace"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &reps2,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "query", Image: "ghcr.io/rainyzhou2/etrace:0.1.0"}},
				},
			},
		},
		Status: appsv1.DeploymentStatus{Replicas: 2, ReadyReplicas: 2, UpdatedReplicas: 2, AvailableReplicas: 2},
	}
	agentDS := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Name: "etrace-agent", Namespace: "etrace"},
		Spec: appsv1.DaemonSetSpec{
			UpdateStrategy: appsv1.DaemonSetUpdateStrategy{
				Type:          appsv1.RollingUpdateDaemonSetStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDaemonSet{MaxUnavailable: &maxUnavail},
			},
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "agent", Image: "ghcr.io/rainyzhou2/etrace:0.1.0"}},
				},
			},
		},
		Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: 4, UpdatedNumberScheduled: 4, NumberReady: 4},
	}
	agentPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "etrace-agent-1",
			Namespace: "etrace",
			Labels:    map[string]string{"app.kubernetes.io/component": "agent"},
		},
		Spec:   corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1"},
	}
	agentAt := func(node string) *corev1.Pod {
		p := agentPod.DeepCopy()
		p.Name = "etrace-agent-" + node
		p.Spec.NodeName = node
		return p
	}
	workerConfig := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: workerSts.Name, Namespace: workerSts.Namespace}, Data: map[string]string{"graph-worker.yaml": "lease: {k8s_enabled: false}"}}
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "etrace-partition-0", Namespace: "etrace"},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &holder,
			LeaseDurationSeconds: &leaseDur,
			RenewTime:            &nowMicro,
		},
	}
	cluster := &fleetv1alpha1.ETraceCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "prod", Namespace: "etrace"},
		Spec: fleetv1alpha1.ETraceClusterSpec{
			ImageRepository:     "ghcr.io/rainyzhou2/etrace",
			Version:             "0.2.0",
			GraphWorkerReplicas: 2,
			AgentCanarySteps:    []string{"25%", "100%"},
		},
		Status: fleetv1alpha1.ETraceClusterStatus{
			Phase:          fleetv1alpha1.ClusterPhaseReady,
			CurrentVersion: "0.1.0",
		},
	}

	cli := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&fleetv1alpha1.ETraceCluster{}).
		WithObjects(workerSts, collectorDep, queryDep, agentDS, agentPod, agentAt("node-2"), agentAt("node-3"), agentAt("node-4"), workerConfig, lease, cluster, migrationConfig(), migrationCredentials()).
		Build()

	rec := &controller.ETraceClusterReconciler{
		Client:          cli,
		HTTPClient:      agentSrv.Client(),
		ControlToken:    "ctrl-secret",
		ReleasePrefix:   "etrace",
		AgentURLForNode: func(string) string { return agentSrv.URL },
	}
	key := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "etrace", Name: "prod"}}

	// Step 1: Upgrade starts by creating schema migration Job -> PhaseMigratingSchema.
	if _, err := rec.Reconcile(ctx, key); err != nil {
		t.Fatalf("step 1 migrate: %v", err)
	}
	var cur fleetv1alpha1.ETraceCluster
	_ = cli.Get(ctx, key.NamespacedName, &cur)
	if cur.Status.Phase != fleetv1alpha1.ClusterPhaseMigratingSchema || cur.Status.MigrationJobName == "" {
		t.Fatalf("expected PhaseMigratingSchema with job name, got %+v", cur.Status)
	}
	// Mark migration Job succeeded.
	var migJob batchv1.Job
	if err := cli.Get(ctx, types.NamespacedName{Namespace: "etrace", Name: cur.Status.MigrationJobName}, &migJob); err != nil {
		t.Fatalf("get migration job: %v", err)
	}
	if c := migJob.Spec.Template.Spec.Containers[0]; len(c.Command) != 4 || c.Command[1] != "migrate" || len(c.Env) != 2 || c.Env[1].ValueFrom.SecretKeyRef.Name != "etrace-clickhouse" || len(c.VolumeMounts) == 0 || !c.VolumeMounts[0].ReadOnly || *migJob.Spec.ActiveDeadlineSeconds != 600 {
		t.Fatal("migration inputs or deadline missing")
	}
	migJob.Status.Succeeded = 1
	migJob.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	if err := cli.Status().Update(ctx, &migJob); err != nil {
		t.Fatalf("update migration job status: %v", err)
	}

	if _, err := rec.Reconcile(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := cli.Get(ctx, key.NamespacedName, &cur); err != nil || cur.Status.Phase != fleetv1alpha1.ClusterPhaseFailed {
		t.Fatal("multi-replica local Lease was not rejected")
	}
	workerConfig.Data["graph-worker.yaml"] = "lease: {k8s_enabled: true}"
	if err := cli.Update(ctx, workerConfig); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, key); err != nil {
		t.Fatalf("step 2 graph worker: %v", err)
	}
	_ = cli.Get(ctx, key.NamespacedName, &cur)
	if cur.Status.Phase != fleetv1alpha1.ClusterPhaseRollingGraphWorker {
		t.Fatalf("expected PhaseRollingGraphWorker, got %s", cur.Status.Phase)
	}
	var sts appsv1.StatefulSet
	_ = cli.Get(ctx, types.NamespacedName{Namespace: "etrace", Name: "etrace-graph-worker"}, &sts)
	if sts.Spec.Template.Spec.Containers[0].Image != "ghcr.io/rainyzhou2/etrace:0.2.0" {
		t.Fatalf("expected graph-worker image updated to 0.2.0, got %s", sts.Spec.Template.Spec.Containers[0].Image)
	}

	// Step 3: Graph Worker ready -> rolls Collector & Query -> PhaseRollingControlPlane.
	if _, err := rec.Reconcile(ctx, key); err != nil {
		t.Fatalf("step 3 control plane: %v", err)
	}
	_ = cli.Get(ctx, key.NamespacedName, &cur)
	if cur.Status.Phase != fleetv1alpha1.ClusterPhaseRollingControlPlane {
		t.Fatalf("expected PhaseRollingControlPlane, got %s", cur.Status.Phase)
	}

	// Step 4: Collector & Query ready -> rolls Agent DaemonSet canary steps -> PhaseCanaryAgent -> PhaseReady!
	for i := 0; i < 3; i++ {
		if _, err := rec.Reconcile(ctx, key); err != nil {
			t.Fatalf("step 4 canary %d: %v", i, err)
		}
	}
	_ = cli.Get(ctx, key.NamespacedName, &cur)
	if cur.Status.Phase != fleetv1alpha1.ClusterPhaseReady || cur.Status.CurrentVersion != "0.2.0" {
		t.Fatalf("expected upgrade Ready at 0.2.0, got phase=%s version=%s", cur.Status.Phase, cur.Status.CurrentVersion)
	}

	// Now trigger Safe Rollback to 0.1.0!
	cur.Spec.Rollback.TargetVersion = "0.1.0"
	cur.Spec.Rollback.DrainTimeoutSeconds = 60
	if err := cli.Update(ctx, &cur); err != nil {
		t.Fatalf("trigger rollback: %v", err)
	}

	// Rollback Step 1: Freeze CAI adaptive capture FIRST!
	if _, err := rec.Reconcile(ctx, key); err != nil {
		t.Fatalf("rollback step 1 freeze: %v", err)
	}
	mu.Lock()
	frozen := agentFrozen
	mu.Unlock()
	if !frozen {
		t.Fatalf("rollback MUST freeze CAI adaptive capture on agents before touching workloads")
	}
	_ = cli.Get(ctx, key.NamespacedName, &cur)
	if cur.Status.Phase != fleetv1alpha1.ClusterPhaseDrainingQueues {
		t.Fatalf("expected PhaseDrainingQueues after freezing CAI, got %s", cur.Status.Phase)
	}

	// Rollback Step 2: While spool_bytes > 0 (8192), stays in DrainingQueues!
	if _, err := rec.Reconcile(ctx, key); err != nil {
		t.Fatalf("rollback step 2 draining: %v", err)
	}
	_ = cli.Get(ctx, key.NamespacedName, &cur)
	if cur.Status.Phase != fleetv1alpha1.ClusterPhaseDrainingQueues {
		t.Fatalf("expected to stay in PhaseDrainingQueues while spool_bytes=8192, got %s", cur.Status.Phase)
	}

	// Simulate spool drained -> scales Graph Worker down to 1 replica -> rolls workloads back to 0.1.0 -> unfreezes CAI -> Ready!
	mu.Lock()
	agentSpoolBytes = 0
	mu.Unlock()

	for i := 0; i < 4; i++ {
		if _, err := rec.Reconcile(ctx, key); err != nil {
			t.Fatalf("rollback progress %d: %v", i, err)
		}
		// Keep fake StatefulSet status synced when scaled down to 1.
		_ = cli.Get(ctx, types.NamespacedName{Namespace: "etrace", Name: "etrace-graph-worker"}, &sts)
		if sts.Spec.Replicas != nil && *sts.Spec.Replicas == 1 {
			sts.Status.Replicas = 1
			sts.Status.ReadyReplicas = 1
			sts.Status.UpdatedReplicas = 1
			_ = cli.Status().Update(ctx, &sts)
		}
	}

	_ = cli.Get(ctx, key.NamespacedName, &cur)
	if cur.Status.Phase != fleetv1alpha1.ClusterPhaseReady || cur.Status.CurrentVersion != "0.1.0" {
		t.Fatalf("expected rollback Ready at 0.1.0, got phase=%s version=%s", cur.Status.Phase, cur.Status.CurrentVersion)
	}
	mu.Lock()
	stillFrozen := agentFrozen
	mu.Unlock()
	if stillFrozen {
		t.Fatalf("expected CAI freeze to be lifted once rollback completed")
	}
}
