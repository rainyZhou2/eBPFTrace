package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	fleet "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type bindingFixture struct {
	rec               CausalityPolicyReconciler
	policy            *fleet.CausalityPolicy
	kube              *listCounter
	calls             map[string]int
	leases            map[string]int64
	lost              []byte
	fail, stale, drop bool
	limit             int
}

func multiFixture(t *testing.T) *bindingFixture {
	t.Helper()
	p := &fleet.CausalityPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: "training", Name: "policy", UID: "policy", Generation: 1},
		Spec: fleet.CausalityPolicySpec{BindingMode: "multi", ClusterUID: "cluster", Generation: 1, AttemptID: "attempt", AllowedProbes: []string{"sched_detail"}}}
	node := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-a", UID: "node-uid"}}
	node.Status.NodeInfo.BootID = "boot"
	objects := []client.Object{agentPod("agent", "10.0.0.1"), node}
	for i, name := range []string{"pod-a", "pod-b"} {
		cid := "containerd://" + strings.Repeat(string('a'+rune(i)), 64)
		pod := &core.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: p.Namespace, Name: name, UID: types.UID(name), Annotations: map[string]string{"etrace.io/target-pid": "999"}},
			Spec: core.PodSpec{NodeName: "worker-a"}, Status: core.PodStatus{Phase: core.PodRunning, ContainerStatuses: []core.ContainerStatus{
				{ContainerID: cid, State: core.ContainerState{Running: &core.ContainerStateRunning{}}}}}}
		objects = append(objects, pod)
		for j := range 4 {
			p.Spec.Targets = append(p.Spec.Targets, fleet.ProbeTarget{JobID: "job", NodeName: "worker-a", NodeUID: "node-uid", BootID: "boot", PodName: name, PodUID: name, ContainerID: cid,
				TargetPID: int32(100 + 4*i + j), ProcessBirth: 1000000, PIDNamespace: 4026531836, SDKSocket: true,
				Members: []fleet.ProcessMember{{GroupUID: "world", MembershipEpoch: 1, Rank: int32(i*4 + j), LocalRank: int32(j)}}})
		}
	}
	f := &bindingFixture{policy: p, kube: testDirectory(t, append(objects, p)...), calls: map[string]int{}, leases: map[string]int64{}, limit: 3}
	f.rec = CausalityPolicyReconciler{Client: f.kube, Tenant: "tenant", AgentNamespace: "agents", ControlToken: "token",
		HTTPClient: &http.Client{Transport: agentTransport(func(req *http.Request) (*http.Response, error) {
			if req.Header.Get("Authorization") != "Bearer token" || req.URL.Scheme != "https" || req.URL.Host != "10.0.0.1:9435" {
				t.Error("unauthenticated control route")
			}
			op := strings.TrimPrefix(req.URL.Path, "/api/v2/control/")
			out := func(value any) (*http.Response, error) {
				data, err := json.Marshal(value)
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(data))}, err
			}
			if op == "status" && req.Method == "GET" {
				f.calls[op]++
				return out(map[string]any{"node_uid": "node-uid", "agent_instance": "instance", "boot_id": "boot", "binding_modes": []string{"multi"},
					"supported_features": []string{"binding_sets_v2"}, "config_digest": strings.Repeat("a", 64), "reason_codes": []string{},
					"effective_limits": map[string]int{"max_entries": f.limit, "max_request_bytes": 32768, "lease_seconds": 90}})
			}
			if (op != "bind" && op != "renew" && op != "unbind") || req.Method != "POST" {
				t.Error("unrecognized operation", op)
				return nil, errors.New("unrecognized operation")
			}
			body, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
			if f.drop {
				f.drop = false
				f.lost = body
				return nil, io.ErrUnexpectedEOF
			}
			if f.lost != nil {
				if !bytes.Equal(body, f.lost) {
					t.Error("non-idempotent retry")
				}
				f.lost = nil
			}
			var envelope struct {
				Instance string            `json:"agent_instance"`
				Entries  []json.RawMessage `json:"entries"`
			}
			if err := json.Unmarshal(body, &envelope); err != nil || envelope.Instance != "instance" || len(envelope.Entries) > f.limit || len(body) > 32768 {
				t.Error("unbounded request or instance mismatch", string(body))
				return nil, errors.New("invalid batch")
			}
			acks := []bindingReceipt{}
			for _, entry := range envelope.Entries {
				var ack bindingReceipt
				var fields map[string]json.RawMessage
				if json.Unmarshal(entry, &ack) != nil || json.Unmarshal(entry, &fields) != nil || !validDigest(ack.BindingID) || ack.Generation <= 0 || string(fields["controller_uid"]) != "\"policy\"" {
					t.Error("invalid lease", string(entry))
				}
				if _, err := strconv.ParseUint(ack.RequestID, 10, 64); err != nil {
					t.Error("bad request sequence")
				}
				f.calls[op]++
				ack.Status = "CLOSED"
				if op == "bind" {
					var session SessionBindRequest
					var scope bindingScope
					if json.Unmarshal(entry, &session) != nil || json.Unmarshal(entry, &scope) != nil || session.TargetPID >= 999 || scope.Tenant != "tenant" || scope.JobID != "job" || !session.Adaptive || !session.LinuxEvents || session.SDKSocket != "/var/run/etrace/jobs/job/events."+strconv.Itoa(int(session.TargetPID))+".sock" || scope.PIDNamespace != 4026531836 {
						t.Error("invalid bind payload", string(entry))
					}
					if f.fail && f.calls[op] == 2 {
						ack.Status = "ERROR"
					} else {
						f.leases[ack.BindingID] = ack.Generation
					}
				} else if len(fields) != 4 {
					t.Error("unexpected mutation fields", string(entry))
				}
				if op == "unbind" {
					if g, ok := f.leases[ack.BindingID]; ok && g != ack.Generation {
						t.Error("stale unbind")
					}
					delete(f.leases, ack.BindingID)
				}
				if f.leases[ack.BindingID] == ack.Generation {
					ack.Status = "ACTIVE"
					ack.Remaining = 90
				}
				if f.stale && op == "bind" {
					ack.Generation--
				}
				acks = append(acks, ack)
			}
			return out(map[string]any{"entries": acks})
		})}}
	return f
}

func (f *bindingFixture) sync(t *testing.T) ctrl.Result {
	t.Helper()
	key := client.ObjectKeyFromObject(f.policy)
	result, err := f.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatal(err)
	}
	current := new(fleet.CausalityPolicy)
	if err := f.kube.Get(t.Context(), key, current); err != nil {
		t.Fatal(err)
	}
	f.policy = current
	return result
}
func (f *bindingFixture) update(t *testing.T) {
	t.Helper()
	f.policy.Generation++
	if err := f.kube.Update(t.Context(), f.policy); err != nil {
		t.Fatal(err)
	}
}

func TestBindingSetLifecycle(t *testing.T) {
	f := multiFixture(t)
	if got := bindingID("tenant", f.policy, f.policy.Spec.Targets[0]); got != "d6f03062a0313cd0e32e6d827cc08d03b9f48db15220b5845c059998fb944beb" {
		t.Fatal("canonical binding digest changed", got)
	}
	f.drop = true
	result := f.sync(t)
	st := f.policy.Status
	if st.BindingPhase != "ACTIVE" || st.ActiveCount != 8 || st.TargetCount != 8 || len(st.BindingPages) != 1 || len(st.ActiveBindings) != 0 || len(f.leases) != 8 || result.RequeueAfter < 25*time.Second || result.RequeueAfter > 30*time.Second {
		t.Fatal(st, f.calls)
	}
	f.sync(t)
	if !reflect.DeepEqual(st, f.policy.Status) || f.calls["renew"] != 8 || f.calls["status"] != 2 || f.kube.queries != 2 {
		t.Fatal("renewal drift", f.calls, f.policy.Status)
	}
	for id := range f.leases {
		delete(f.leases, id)
		break
	}
	f.sync(t)
	if f.policy.Status.Generation <= st.Generation || len(f.leases) != 8 || f.calls["bind"] != 9 {
		t.Fatal("expired binding failed to advance", f.policy.Status, f.calls)
	}
	f.policy.Spec.BindingMode = "single"
	f.update(t)
	f.sync(t)
	if len(f.leases) != 0 || f.calls["unbind"] != 8 || len(f.policy.Finalizers) != 0 || f.policy.Status.BindingPhase != "CLOSED" {
		t.Fatal(f.policy.Status, f.calls)
	}
}

func TestIncompleteBindingNeverPublished(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		f := multiFixture(t)
		f.fail = !corrupt
		f.stale = corrupt
		f.sync(t)
		st := f.policy.Status
		if len(f.leases) != 0 || f.calls["unbind"] != 8 || st.BindingPhase == "ACTIVE" || len(st.BindingErrors) == 0 || st.ActiveCount != 0 {
			t.Fatal(st, f.calls)
		}
	}
}

func TestLeaderTakeoverAfterInterruptedPrepare(t *testing.T) {
	f := multiFixture(t)
	base := f.rec.HTTPClient.Transport
	var prepared *fleet.CausalityPolicy
	f.rec.HTTPClient.Transport = agentTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/api/v2/control/bind" && prepared == nil {
			prepared = new(fleet.CausalityPolicy)
			if err := f.kube.Get(req.Context(), client.ObjectKeyFromObject(f.policy), prepared); err != nil {
				return nil, err
			}
		}
		return base.RoundTrip(req)
	})
	f.sync(t)
	if prepared == nil || prepared.Status.BindingPhase != "PREPARE" || len(prepared.Status.BindingPages) == 0 {
		t.Fatal("bind sent before durable prepare")
	}
	f.policy.Status = prepared.Status
	if err := f.kube.Status().Update(t.Context(), f.policy); err != nil {
		t.Fatal(err)
	}
	f.sync(t)
	if f.calls["renew"] != 0 || f.calls["unbind"] != 8 || f.calls["bind"] != 16 ||
		f.policy.Status.Generation <= prepared.Status.Generation || f.policy.Status.BindingPhase != "ACTIVE" {
		t.Fatal("adopted unconfirmed generation", f.policy.Status, f.calls)
	}
}

func TestRenewUnaffectedProcessesAndFenceRevocation(t *testing.T) {
	f := multiFixture(t)
	f.sync(t)
	target := f.policy.Spec.Targets[0]
	generation := f.policy.Status.Generation
	f.policy.Spec.Targets = f.policy.Spec.Targets[1:]
	f.update(t)
	f.sync(t)
	if f.calls["unbind"] != 0 || f.calls["renew"] != 7 || len(f.policy.Status.BindingErrors) == 0 {
		t.Fatal(f.calls, f.policy.Status)
	}
	target.RevokeGeneration = generation - 1
	f.policy.Spec.Targets = append(f.policy.Spec.Targets, target)
	f.update(t)
	f.sync(t)
	if f.calls["unbind"] != 0 || len(f.policy.Status.BindingErrors) == 0 {
		t.Fatal("stale revoke accepted")
	}
	f.policy.Spec.Targets[7].RevokeGeneration = generation
	f.update(t)
	f.sync(t)
	if f.calls["unbind"] != 1 || len(f.leases) != 7 || f.policy.Status.ActiveCount != 7 {
		t.Fatal(f.calls, f.policy.Status)
	}
}

func TestContainerRestartOnlyReplacesThatContainer(t *testing.T) {
	f := multiFixture(t)
	f.sync(t)
	key := client.ObjectKey{Name: "pod-a", Namespace: "training"}
	var pod core.Pod
	if err := f.kube.Get(t.Context(), key, &pod); err != nil {
		t.Fatal(err)
	}
	cid := "containerd://" + strings.Repeat("c", 64)
	pod.Status.ContainerStatuses[0].ContainerID = cid
	if err := f.kube.Status().Update(t.Context(), &pod); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		f.policy.Spec.Targets[i].ContainerID = cid
		f.policy.Spec.Targets[i].ProcessBirth++
	}
	f.update(t)
	f.sync(t)
	if f.calls["renew"] != 4 || f.calls["bind"] != 12 || f.calls["unbind"] != 4 || f.policy.Status.ActiveCount != 8 {
		t.Fatal(f.calls, f.policy.Status)
	}
}

func TestInvalidBindingTargetRejectsEntireSet(t *testing.T) {
	for _, mutate := range []func(*fleet.ProbeTarget){
		func(t *fleet.ProbeTarget) { t.PodUID = "other" }, func(t *fleet.ProbeTarget) { t.BootID = "other" },
		func(t *fleet.ProbeTarget) { t.NodeUID = "other" }, func(t *fleet.ProbeTarget) { t.TargetPID = 101 },
		func(t *fleet.ProbeTarget) { t.ProcessBirth = 0 }, func(t *fleet.ProbeTarget) { t.ContainerID = "short" },
	} {
		f := multiFixture(t)
		mutate(&f.policy.Spec.Targets[0])
		f.update(t)
		f.sync(t)
		if f.calls["bind"] != 0 || len(f.policy.Status.BindingErrors) == 0 || len(f.policy.Status.BindingPages) > 0 {
			t.Fatal(f.calls, f.policy.Status)
		}
	}
}

func TestDeletePolicyDrainsAndReleasesFinalizer(t *testing.T) {
	f := multiFixture(t)
	f.sync(t)
	if err := f.kube.Delete(t.Context(), f.policy); err != nil {
		t.Fatal(err)
	}
	if _, err := f.rec.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.policy)}); err != nil {
		t.Fatal(err)
	}
	if len(f.leases) != 0 || f.calls["unbind"] != 8 {
		t.Fatal("deletion did not drain", f.calls)
	}
}

func TestBindingPagesAreBoundedAndTamperEvident(t *testing.T) {
	f := multiFixture(t)
	f.limit = 64
	for i := len(f.policy.Spec.Targets); i < 66; i++ {
		next := f.policy.Spec.Targets[0]
		next.TargetPID = int32(i + 100)
		next.Members = nil
		f.policy.Spec.Targets = append(f.policy.Spec.Targets, next)
	}
	f.update(t)
	f.sync(t)
	if f.policy.Status.ActiveCount != 66 || len(f.policy.Status.BindingPages) != 2 {
		t.Fatal(f.policy.Status)
	}
	for range 3 {
		clear(f.leases)
		f.sync(t)
	}
	var pages core.ConfigMapList
	if err := f.kube.List(t.Context(), &pages, client.InNamespace("training")); err != nil || len(pages.Items) != 4 {
		t.Fatal(err, len(pages.Items))
	}
	ref := f.policy.Status.BindingPages[0]
	var page core.ConfigMap
	if err := f.kube.Get(t.Context(), client.ObjectKey{Namespace: "training", Name: ref.ConfigMap}, &page); err != nil {
		t.Fatal(err)
	}
	page.Data["bindings.json"] = "[]"
	if err := f.kube.Update(t.Context(), &page); err != nil {
		t.Fatal(err)
	}
	binds := f.calls["bind"]
	_, err := f.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.policy)})
	if err == nil || f.calls["bind"] != binds {
		t.Fatal("untrusted journal used for activation")
	}
}

func TestBindingSetIdentityAndPageLimits(t *testing.T) {
	f := multiFixture(t)
	target := f.policy.Spec.Targets[0]
	first := bindingID("tenant", f.policy, target)
	if bindingID("second", f.policy, target) == first {
		t.Fatal("tenant overlap")
	}
	clone := f.policy.DeepCopy()
	clone.Spec.Targets[0].Members[0].Rank = 7
	if f.policy.Spec.Targets[0].Members[0].Rank == 7 {
		t.Fatal("membership aliases cache")
	}
	if bindingID("tenant", clone, clone.Spec.Targets[0]) != first {
		t.Fatal("rank replaced process identity")
	}
	target.ProcessBirth++
	if bindingID("tenant", f.policy, target) == first {
		t.Fatal("reused PID identity")
	}
	a := bindingClient{}
	a.caps.Limits.Entries = 64
	a.caps.Limits.Bytes = 250
	batches, err := a.batches([]bindingRequest{{BindingID: first}, {BindingID: first}})
	if err != nil || len(batches) != 2 {
		t.Fatal(err, len(batches))
	}
	a.caps.Limits.Bytes = 80
	if _, err := a.batches([]bindingRequest{{BindingID: first}}); err == nil {
		t.Fatal("oversized request accepted")
	}
}
