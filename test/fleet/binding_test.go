package fleet_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	fleet "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/controller"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/webhook"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

func TestDryRunDoesNotAllocateIdentityOrIssueTokens(t *testing.T) {
	cli := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
	mutator := webhook.PodMutator{Client: cli}
	var req admission.Request
	req.Namespace = "training"
	req.DryRun = ptr.To(true)
	ctx := admission.NewContextWithRequest(context.Background(), req)
	pod := core.Pod{ObjectMeta: metav1.ObjectMeta{Name: "worker", Annotations: map[string]string{webhook.AnnotationInstrument: "otel"}}}
	if err := mutator.Default(ctx, &pod); err != nil || pod.Namespace != "training" || pod.Annotations[webhook.AnnotationInjected] != "true" {
		t.Fatalf("preview: %v", err)
	}
	var cm core.ConfigMapList
	var secrets core.SecretList
	if cli.List(ctx, &cm) != nil || cli.List(ctx, &secrets) != nil || len(cm.Items)+len(secrets.Items) != 0 {
		t.Fatal("dry run persisted objects")
	}
}

func TestBindingIdentityRenewalAndCleanup(t *testing.T) {
	ctx := context.Background()
	policy := &fleet.CausalityPolicy{ObjectMeta: metav1.ObjectMeta{Name: "instrument", Namespace: "training", UID: "policy"}, Spec: fleet.CausalityPolicySpec{AllowedProbes: []string{"sched_detail"}}}
	pod := &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: "rank", Namespace: policy.Namespace, UID: "first", Annotations: map[string]string{webhook.AnnotationJobID: "train"}}, Spec: core.PodSpec{NodeName: "a"}, Status: core.PodStatus{Phase: core.PodRunning, ContainerStatuses: []core.ContainerStatus{{Name: "rank", ContainerID: "containerd://first"}}}}
	cli := fake.NewClientBuilder().WithScheme(testScheme(t)).WithStatusSubresource(policy, pod).WithObjects(policy, pod).Build()
	var mu sync.Mutex
	live := map[string]string{}
	deletes, failDelete, badReceipt := 0, false, true
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		node := strings.Split(r.URL.Path, "/")[1]
		switch r.Method {
		case http.MethodDelete:
			if r.Header.Get("If-Match") == "" || live[node] != r.Header.Get("If-Match") {
				t.Error("stale or unfenced delete")
			}
			if failDelete {
				failDelete = false
				w.WriteHeader(503)
				return
			}
			delete(live, node)
			deletes++
		case http.MethodPut:
			var b controller.SessionBindRequest
			if json.NewDecoder(r.Body).Decode(&b) != nil || b.BindingID == "" || b.PodUID == "" || b.TargetPID != 123 {
				t.Error("bad bind")
			}
			if len(live) > 0 && live[node] != b.BindingID {
				t.Error("replaced before unbind")
			}
			live[node] = b.BindingID
			if badReceipt {
				badReceipt = false
				b.BindingID = "other"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"bound": true, "job_id": "train", "target_pid": b.TargetPID, "binding_id": b.BindingID})
		default:
			t.Error("unexpected method")
		}
	}))
	defer agent.Close()
	rec := controller.CausalityPolicyReconciler{Client: cli, HTTPClient: agent.Client(), AgentURLForNode: func(node string) string { return agent.URL + "/" + node }}
	check := func(active int, failed bool, deleted int) string {
		t.Helper()
		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(policy)}
		result, err := rec.Reconcile(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if err = cli.Get(ctx, req.NamespacedName, policy); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		s := policy.Status
		if len(s.ActiveBindings) != active || (len(s.BindingErrors) > 0) != failed || deletes != deleted || (active > 0 && result.RequeueAfter <= 0) {
			t.Fatalf("status=%+v deletes=%d", s, deletes)
		}
		if active == 0 {
			return ""
		}
		b := s.ActiveBindings[0]
		if live[b.NodeName] != b.BindingID {
			t.Fatal("wrong owner")
		}
		return b.BindingID
	}
	update := func(status bool) {
		t.Helper()
		var err error
		if status {
			err = cli.Status().Update(ctx, pod)
		} else {
			err = cli.Update(ctx, pod)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	check(0, true, 0)
	for _, pid := range []string{"0", "-1", "2147483648", "123"} {
		pod.Annotations["etrace.io/target-pid"] = pid
		update(false)
		check(0, true, 0)
	}
	old := check(1, false, 0)
	if check(1, false, 0) != old {
		t.Fatal("renewal changed identity")
	}
	pod.Status.ContainerStatuses[0].ContainerID = "containerd://second"
	update(true)
	mu.Lock()
	failDelete = true
	mu.Unlock()
	check(1, true, 0)
	if check(1, false, 1) == old {
		t.Fatal("restart reused binding")
	}
	pod.Spec.NodeName = "b"
	update(false)
	check(1, false, 2)
	pod.Status.Phase = core.PodFailed
	update(true)
	check(0, false, 3)
	check(0, false, 3)
	if err := cli.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	pod.ResourceVersion = ""
	pod.UID = types.UID("replacement")
	pod.Status.Phase = core.PodRunning
	if err := cli.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	check(1, false, 3)
	if err := cli.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	check(0, false, 4)
	check(0, false, 4)
}
