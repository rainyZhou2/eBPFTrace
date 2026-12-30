package controller

import (
	"context"
	"crypto/sha256"
	"errors"
	"maps"
	"math"
	"reflect"
	"slices"
	"sync"
	"time"

	fleet "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/webhook"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const bindingFinalizer = "fleet.etrace.io/revoke-bindings"

type bindingSync struct {
	reconciler        *CausalityPolicyReconciler
	policy            *fleet.CausalityPolicy
	stop              bool
	agents            map[string]*bindingClient
	failures          map[string]string
	leases            bindingJournal
	desired           map[string]desiredBinding
	revoke            map[string]int64
	terminal          map[string]string
	requested, active int32
	generation        int64
}

func (s *bindingSync) fail(key, reason string) {
	if len(s.failures) < maxBindingErrors && s.failures[key] == "" {
		s.failures[key] = reason
	}
}

func walkNodes(ctx context.Context, nodes []string, fn func(string)) {
	jobs := make(chan string)
	var workers sync.WaitGroup
	for range min(8, len(nodes)) {
		workers.Go(func() {
			for name := range jobs {
				fn(name)
			}
		})
	}
send:
	for _, name := range nodes {
		select {
		case jobs <- name:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	workers.Wait()
}

func (s *bindingSync) discover(ctx context.Context, d *agentDirectory, pods []core.Pod) {
	nodes := map[string]bool{}
	for _, b := range s.leases {
		nodes[b.NodeName] = true
	}
	if !s.stop {
		for _, t := range s.policy.Spec.Targets {
			nodes[t.NodeName] = true
		}
		if len(s.policy.Spec.Targets) == 0 {
			for i := range pods {
				if pods[i].Status.Phase == core.PodRunning {
					nodes[pods[i].Spec.NodeName] = true
				}
			}
		}
	}
	if len(nodes) > maxPolicyNodes {
		s.fail("policy", "too many target nodes")
		return
	}
	d.load(ctx)
	names := slices.Sorted(maps.Keys(nodes))
	reasons := map[string]string{}
	var mu sync.Mutex
	walkNodes(ctx, names, func(name string) {
		agent, reason := d.negotiate(ctx, name)
		if agent != nil {
			var node core.Node
			if err := s.reconciler.Client.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil || string(node.UID) != agent.caps.NodeUID || node.Status.NodeInfo.BootID != agent.caps.BootID || !node.DeletionTimestamp.IsZero() {
				agent, reason = nil, "Kubernetes node or boot identity mismatch"
			}
		}
		mu.Lock()
		if agent != nil {
			s.agents[name] = agent
		} else {
			reasons[name] = reason
		}
		mu.Unlock()
	})
	for i := range pods {
		if reason := reasons[pods[i].Spec.NodeName]; reason != "" {
			s.fail(pods[i].Name, reason)
		}
	}
	if len(pods) == 0 {
		for _, name := range names {
			if reason := reasons[name]; reason != "" {
				s.fail(name, reason)
			}
		}
	}
}

func (s *bindingSync) plan(pods []core.Pod) {
	if s.stop {
		return
	}
	p := s.policy
	if len(p.Spec.Targets) == 0 {
		if len(s.failures) == 0 {
			s.fail("policy", "explicit process targets required")
		}
		return
	}
	if len(p.Spec.Targets) > maxPolicyTargets || p.UID == "" || p.Spec.Generation <= 0 || !webhook.ValidJobID(s.reconciler.Tenant) ||
		!webhook.ValidJobID(p.Spec.ClusterUID) || !webhook.ValidJobID(p.Spec.AttemptID) || len(p.Spec.AllowedProbes) == 0 || len(p.Spec.AllowedProbes) > 64 {
		s.fail("policy", "invalid multi-binding scope, generation, target count or probe policy")
		return
	}
	selected := map[string]*core.Pod{}
	for i := range pods {
		selected[pods[i].Name] = &pods[i]
	}
	covered := map[string]bool{}
	type process struct {
		node string
		pid  int32
	}
	seen := map[process]bool{}
	for _, t := range p.Spec.Targets {
		id := bindingID(s.reconciler.Tenant, p, t)
		if t.RevokeGeneration != 0 {
			if t.RevokeGeneration < 1 || s.revoke[id] != 0 {
				s.fail(t.PodName, "invalid revocation")
				continue
			}
			s.revoke[id] = t.RevokeGeneration
			covered[t.PodName] = true
			continue
		}
		pod := selected[t.PodName]
		if pod != nil && string(pod.UID) == t.PodUID && pod.Spec.NodeName == t.NodeName && (pod.Status.Phase == core.PodSucceeded || pod.Status.Phase == core.PodFailed) {
			if webhook.ValidJobID(t.JobID) {
				s.terminal[t.PodName] = t.JobID
			}
			continue
		}
		s.requested++
		covered[t.PodName] = true
		key := process{t.NodeUID, t.TargetPID}
		if seen[key] {
			s.fail(t.PodName, "duplicate host process")
			continue
		}
		seen[key] = true
		b, reason := s.reconciler.target(p, t, pod, s.agents[t.NodeName])
		if reason != "" {
			s.fail(t.PodName, reason)
			continue
		}
		s.desired[id] = b
	}
	for id := range s.revoke {
		if b, ok := s.desired[id]; ok {
			s.fail(b.lease.PodName, "cannot bind and revoke the same identity")
			delete(s.desired, id)
		}
	}
	for i := range pods {
		pod := &pods[i]
		if pod.Status.Phase == core.PodRunning && pod.DeletionTimestamp.IsZero() && !covered[pod.Name] {
			s.fail(pod.Name, "no approved targets for selected Pod")
		}
	}
}

type requestsByNode map[string][]bindingRequest

func (s *bindingSync) submit(ctx context.Context, operation string, requests requestsByNode) map[string]string {
	result := map[string]string{}
	var mu sync.Mutex
	walkNodes(ctx, slices.Sorted(maps.Keys(requests)), func(name string) {
		if agent := s.agents[name]; agent != nil {
			acks := agent.send(ctx, operation, requests[name])
			mu.Lock()
			maps.Copy(result, acks)
			mu.Unlock()
		}
	})
	return result
}

func (s *bindingSync) request(b bindingLease) bindingRequest {
	return bindingRequest{ControllerUID: string(s.policy.UID), BindingID: b.ID, Generation: b.Generation}
}

// A missing row in a policy or a partial Pod list never authorizes a delete.
func (s *bindingSync) departed(ctx context.Context, b bindingLease) bool {
	reader := s.reconciler.APIReader
	if reader == nil {
		reader = s.reconciler.Client
	}
	var pod core.Pod
	err := reader.Get(ctx, client.ObjectKey{Name: b.PodName, Namespace: s.policy.Namespace}, &pod)
	return apierrors.IsNotFound(err) || (err == nil && (string(pod.UID) != b.PodUID || pod.Spec.NodeName != b.NodeName || !currentContainer(&pod, b.ContainerID)))
}

func (s *bindingSync) refresh(ctx context.Context) {
	closeSet, renewSet := requestsByNode{}, requestsByNode{}
	for _, old := range s.leases.ordered() {
		a := s.agents[old.NodeName]
		if a == nil || a.caps.NodeUID != old.NodeUID {
			s.fail(old.PodName, "previous Agent identity unavailable")
			continue
		}
		if a.caps.BootID != old.BootID {
			delete(s.leases, old.ID)
			continue
		}
		want, exists := s.desired[old.ID]
		if generation := s.revoke[old.ID]; generation != 0 && generation != old.Generation {
			s.fail(old.PodName, "stale revoke generation")
			continue
		}
		switch {
		case s.stop || old.Rollback || s.revoke[old.ID] == old.Generation || (exists && want.lease.Config != old.Config) || (!exists && s.departed(ctx, old)):
			closeSet[old.NodeName] = append(closeSet[old.NodeName], s.request(old))
		case exists:
			renewSet[old.NodeName] = append(renewSet[old.NodeName], s.request(old))
		default:
			s.fail(old.PodName, "original binding and generation required to revoke")
		}
	}
	for _, operation := range []string{"unbind", "renew"} {
		batch := closeSet
		if operation == "renew" {
			batch = renewSet
		}
		acks := s.submit(ctx, operation, batch)
		for _, node := range slices.Sorted(maps.Keys(batch)) {
			for _, req := range batch[node] {
				b := s.leases[req.BindingID]
				switch acks[b.ID] {
				case "CLOSED":
					delete(s.leases, b.ID)
				case "ACTIVE":
					s.active++
				default:
					s.fail(b.PodName, "Agent "+operation+" not acknowledged")
				}
			}
		}
	}
}

func (s *bindingSync) commit(ctx context.Context, phase string) error {
	r, p := s.reconciler, s.policy
	refs, err := r.writeJournal(ctx, p, s.leases)
	if err != nil {
		return err
	}
	status := p.Status
	status.BindingPhase = phase
	status.Generation = s.generation
	status.ObservedGeneration = p.Generation
	status.TargetCount = s.requested
	status.ActiveCount = s.active
	status.BindingPages = refs
	status.BindingErrors = nil
	if len(s.failures) > 0 {
		status.BindingErrors = maps.Clone(s.failures)
	}
	if reflect.DeepEqual(status, p.Status) {
		return nil
	}
	p.Status = status
	return r.Client.Status().Update(ctx, p)
}

func (s *bindingSync) activate(ctx context.Context) error {
	p := s.policy
	requests, rollback := requestsByNode{}, requestsByNode{}
	if s.generation == math.MaxInt64 {
		return errors.New("binding generation exhausted")
	}
	next := max(s.generation+1, p.Spec.Generation, time.Now().UnixNano())
	for _, id := range slices.Sorted(maps.Keys(s.desired)) {
		if _, exists := s.leases[id]; exists {
			continue
		}
		b := s.desired[id]
		b.lease.Generation = next
		// A successor must revoke an interrupted prepare before reusing any of its targets.
		b.lease.Rollback = true
		b.request.Generation = next
		s.leases[id] = b.lease
		requests[b.lease.NodeName] = append(requests[b.lease.NodeName], b.request)
		rollback[b.lease.NodeName] = append(rollback[b.lease.NodeName], s.request(b.lease))
	}
	if len(requests) == 0 {
		return nil
	}
	if controllerutil.AddFinalizer(p, bindingFinalizer) {
		if err := s.reconciler.Client.Update(ctx, p); err != nil {
			return err
		}
	}
	s.generation = next
	if err := s.commit(ctx, "PREPARE"); err != nil {
		return err
	}
	acks := s.submit(ctx, "bind", requests)
	for _, b := range s.leases.ordered() {
		if b.Generation == next && acks[b.ID] != "ACTIVE" {
			s.fail(b.PodName, "binding set not fully acknowledged")
		}
	}
	if len(s.failures) == 0 {
		for id, b := range s.leases {
			if b.Generation == next {
				b.Rollback = false
				s.leases[id] = b
			}
		}
		s.active = int32(len(s.leases))
		return nil
	}
	closed := s.submit(ctx, "unbind", rollback)
	for _, b := range s.leases.ordered() {
		if b.Generation != next {
			continue
		}
		if closed[b.ID] == "CLOSED" {
			delete(s.leases, b.ID)
		} else {
			b.Rollback = true
			s.leases[b.ID] = b
			s.fail(b.PodName, "rollback pending")
		}
	}
	return nil
}

func (r *CausalityPolicyReconciler) reconcileBindings(ctx context.Context, p *fleet.CausalityPolicy, pods []core.Pod) (ctrl.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 24*time.Second)
	defer cancel()
	leases, err := r.readJournal(ctx, p)
	if err != nil {
		return ctrl.Result{}, err
	}
	s := bindingSync{reconciler: r, policy: p, leases: leases, stop: p.Spec.BindingMode != "multi" || !p.DeletionTimestamp.IsZero(),
		agents: map[string]*bindingClient{}, failures: map[string]string{}, desired: map[string]desiredBinding{}, revoke: map[string]int64{}, terminal: map[string]string{}, generation: p.Status.Generation}
	agents := agentDirectory{reconciler: r, namespace: p.Namespace}
	s.discover(ctx, &agents, pods)
	s.plan(pods)
	if err := r.verifyPolicy(ctx, p); err != nil {
		return ctrl.Result{}, err
	}
	if len(s.failures) == 0 && len(p.Status.ActiveBindings) > 0 {
		var remaining []fleet.ActiveProbeBinding
		for _, b := range p.Status.ActiveBindings {
			if b.BindingID == "" || agents.unbind(ctx, b) != nil {
				s.fail(b.PodName, "legacy unbind pending")
				remaining = append(remaining, b)
			}
		}
		p.Status.ActiveBindings = remaining
		if err := r.Client.Status().Update(ctx, p); err != nil {
			return ctrl.Result{}, err
		}
	}
	s.refresh(ctx)
	if !s.stop && len(s.failures) == 0 {
		if err := s.activate(ctx); err != nil {
			return ctrl.Result{}, err
		}
	}
	if len(s.terminal) > 0 && len(s.failures) == 0 && p.Spec.ArchiveOnTerminal {
		seen := map[string]bool{}
		for _, a := range p.Status.ArchivedDiagnoses {
			seen[a.PodName+":"+a.JobID+":"+a.PodUID] = true
		}
		next := slices.Clone(p.Status.ArchivedDiagnoses)
		for i := range pods {
			if len(s.failures) >= maxBindingErrors {
				break
			}
			if job := s.terminal[pods[i].Name]; job != "" {
				if err := r.archiveTerminal(ctx, p, &pods[i], job, seen, &next, s.failures); err != nil {
					return ctrl.Result{}, err
				}
			}
		}
		if !reflect.DeepEqual(next, p.Status.ArchivedDiagnoses) {
			p.Status.ArchivedDiagnoses = next
			if err := r.Client.Status().Update(ctx, p); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	phase := "PREPARE"
	switch {
	case s.stop && len(s.leases) > 0:
		phase = "DRAINING"
	case len(s.failures) == 0 && len(s.leases) == 0:
		phase = "CLOSED"
	case len(s.failures) == 0 && s.active == s.requested:
		phase = "ACTIVE"
	}
	if err := s.commit(ctx, phase); err != nil {
		return ctrl.Result{}, err
	}
	if s.stop && len(s.leases) == 0 && controllerutil.RemoveFinalizer(p, bindingFinalizer) {
		if err := r.Client.Update(ctx, p); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	if len(s.failures) > 0 {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	if s.active > 0 {
		hash := sha256.Sum256([]byte(p.UID))
		return ctrl.Result{RequeueAfter: 30*time.Second - time.Duration(hash[0])*15*time.Millisecond}, nil
	}
	return ctrl.Result{}, nil
}
