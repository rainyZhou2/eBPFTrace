package controller

import (
	"context"
	"maps"
	"slices"

	fleet "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const policyNodeIndex = "fleet.etrace.io/target-node"

func targetNodes(obj client.Object) []string {
	p := obj.(*fleet.CausalityPolicy)
	nodes := map[string]bool{}
	if p.Spec.BindingMode == "multi" {
		for _, target := range p.Spec.Targets {
			nodes[target.NodeName] = true
		}
	}
	for _, page := range p.Status.BindingPages {
		nodes[page.NodeName] = true
	}
	return slices.Collect(maps.Keys(nodes))
}

func (r *CausalityPolicyReconciler) affected(ctx context.Context, obj client.Object) []reconcile.Request {
	found := map[reconcile.Request]bool{}
	include := func(policy *fleet.CausalityPolicy) {
		found[reconcile.Request{NamespacedName: client.ObjectKeyFromObject(policy)}] = true
	}
	var node string
	switch changed := obj.(type) {
	case *core.Node:
		node = changed.Name
	case *core.Pod:
		if changed.Namespace == r.AgentNamespace && changed.Labels["app.kubernetes.io/component"] == "agent" {
			node = changed.Spec.NodeName
		}
		var local fleet.CausalityPolicyList
		if err := r.Client.List(ctx, &local, client.InNamespace(changed.Namespace)); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "listing policies on Pod event")
		}
		for i := range local.Items {
			p := &local.Items[i]
			if p.Spec.BindingMode == "multi" {
				selector, err := metav1.LabelSelectorAsSelector(&p.Spec.PodSelector)
				if err != nil || !selector.Matches(labels.Set(changed.Labels)) {
					continue
				}
			}
			include(p)
		}
	}
	if node != "" {
		var indexed fleet.CausalityPolicyList
		if err := r.Client.List(ctx, &indexed, client.MatchingFields{policyNodeIndex: node}); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "listing policies on node change")
		}
		for i := range indexed.Items {
			include(&indexed.Items[i])
		}
	}
	return slices.Collect(maps.Keys(found))
}

func (r *CausalityPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &fleet.CausalityPolicy{}, policyNodeIndex, targetNodes); err != nil {
		return err
	}
	changed := predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() || !e.ObjectOld.GetDeletionTimestamp().Equal(e.ObjectNew.GetDeletionTimestamp())
	}}
	nodeChanged := predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		a, b := e.ObjectOld.(*core.Node), e.ObjectNew.(*core.Node)
		return a.UID != b.UID || a.Status.NodeInfo.BootID != b.Status.NodeInfo.BootID || !a.DeletionTimestamp.Equal(b.DeletionTimestamp)
	}}
	return ctrl.NewControllerManagedBy(mgr).
		For(&fleet.CausalityPolicy{}, builder.WithPredicates(changed)).
		Watches(&core.Pod{}, handler.EnqueueRequestsFromMapFunc(r.affected)).
		Watches(&core.Node{}, handler.EnqueueRequestsFromMapFunc(r.affected), builder.WithPredicates(nodeChanged)).
		Complete(r)
}
