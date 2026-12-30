package controller

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	fleet "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/webhook"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type listCounter struct {
	client.Client
	queries int
}

func (c *listCounter) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	var options client.ListOptions
	options.ApplyOptions(opts)
	if options.Namespace == "agents" {
		c.queries++
	}
	return c.Client.List(ctx, list, opts...)
}

type agentTransport func(*http.Request) (*http.Response, error)

func (f agentTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func agentPod(name, addr string) *core.Pod {
	return &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "agents",
		Labels: map[string]string{"app.kubernetes.io/component": "agent"}},
		Spec: core.PodSpec{NodeName: "worker-a"}, Status: core.PodStatus{Phase: core.PodRunning, PodIP: addr}}
}

func testDirectory(t *testing.T, objects ...client.Object) *listCounter {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := core.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := fleet.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return &listCounter{Client: fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&fleet.CausalityPolicy{}).
		WithObjects(objects...).Build()}
}

func TestDirectorySnapshotAndReplacement(t *testing.T) {
	ctx := t.Context()
	first := agentPod("first", "2001:db8::1")
	kube := testDirectory(t, first)
	rec := &CausalityPolicyReconciler{Client: kube, AgentNamespace: "agents"}
	directory := agentDirectory{reconciler: rec, namespace: "train"}
	for range 500 {
		url, err := directory.lookup(ctx, "worker-a")
		if err != nil || url != "https://[2001:db8::1]:9435" {
			t.Fatal(url, err)
		}
		if _, err := directory.lookup(ctx, "missing"); err == nil {
			t.Fatal("invented node endpoint")
		}
	}
	if kube.queries != 1 {
		t.Fatalf("listed %d times", kube.queries)
	}
	if err := kube.Create(ctx, agentPod("second", "10.0.0.2")); err != nil {
		t.Fatal(err)
	}
	directory = agentDirectory{reconciler: rec}
	if _, err := directory.lookup(ctx, "worker-a"); err == nil {
		t.Fatal("ambiguous node accepted")
	}
	if err := kube.Delete(ctx, first); err != nil {
		t.Fatal(err)
	}
	directory = agentDirectory{reconciler: rec}
	url, err := directory.lookup(ctx, "worker-a")
	if err != nil || url != "https://10.0.0.2:9435" || kube.queries != 3 {
		t.Fatal(url, err, kube.queries)
	}
}

func TestRejectMultiWithoutCompatibleProtocol(t *testing.T) {
	for _, test := range []struct{ status, want string }{
		{`{"node":"worker-a","spool_bytes":0,"adaptive_frozen":false}`, "Agent does not advertise"},
		{`{"node":"worker-a","spool_bytes":0,"adaptive_frozen":false,"binding_modes":["multi"]}`, "no compatible multi-binding"},
		{`{}`, "capability unavailable"},
	} {
		policy := &fleet.CausalityPolicy{ObjectMeta: metav1.ObjectMeta{Name: "policy", Namespace: "train", UID: "policy"},
			Spec: fleet.CausalityPolicySpec{BindingMode: "multi"}}
		var objects = []client.Object{policy, agentPod("agent", "10.0.0.1")}
		for _, name := range []string{"pod-a", "pod-b"} {
			objects = append(objects, &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "train", UID: types.UID(name),
				Annotations: map[string]string{webhook.AnnotationJobID: "training", "etrace.io/target-pid": "123"}},
				Spec: core.PodSpec{NodeName: "worker-a"}, Status: core.PodStatus{Phase: core.PodRunning,
					ContainerStatuses: []core.ContainerStatus{{ContainerID: "containerd://" + name}}}})
		}
		kube := testDirectory(t, objects...)
		reads := 0
		rec := CausalityPolicyReconciler{Client: kube, AgentNamespace: "agents", ControlToken: "token",
			HTTPClient: &http.Client{Transport: agentTransport(func(req *http.Request) (*http.Response, error) {
				if req.Method != "GET" || req.URL.Path != "/api/v2/control/status" {
					t.Fatal("legacy mutation for multi")
				}
				reads++
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(test.status))}, nil
			})}}
		key := client.ObjectKeyFromObject(policy)
		if _, err := rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		if err := kube.Get(t.Context(), key, policy); err != nil {
			t.Fatal(err)
		}
		if reads != 1 || kube.queries != 1 || len(policy.Status.ActiveBindings) != 0 || len(policy.Status.BindingErrors) != 2 ||
			!strings.Contains(policy.Status.BindingErrors["pod-b"], test.want) {
			t.Fatal(reads, kube.queries, policy.Status)
		}
	}
}
