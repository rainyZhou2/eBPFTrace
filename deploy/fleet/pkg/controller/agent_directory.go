package controller

import (
	"context"
	"fmt"
	"net"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Keep endpoint and capability lookups within one reconciliation. The next pass
// must observe replacement Pods even when a previous lookup failed.
type agentDirectory struct {
	reconciler *CausalityPolicyReconciler
	namespace  string
	endpoints  map[string]string
	listErr    error
}

func (d *agentDirectory) load(ctx context.Context) {
	r := d.reconciler
	ns := d.namespace
	if r.AgentNamespace != "" {
		ns = r.AgentNamespace
	}
	var pods corev1.PodList
	d.endpoints = make(map[string]string)
	d.listErr = r.Client.List(ctx, &pods, client.InNamespace(ns), client.MatchingLabels{"app.kubernetes.io/component": "agent"})
	if d.listErr != nil {
		return
	}
	port := r.ControlPort
	if port <= 0 {
		port = 9435
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		name := pod.Spec.NodeName
		if name == "" || pod.Status.Phase != corev1.PodRunning || !pod.DeletionTimestamp.IsZero() || net.ParseIP(pod.Status.PodIP) == nil {
			continue
		}
		if _, exists := d.endpoints[name]; exists {
			d.endpoints[name] = ""
			continue
		}
		d.endpoints[name] = "https://" + net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(port))
	}
}

func (d *agentDirectory) lookup(ctx context.Context, node string) (string, error) {
	if override := d.reconciler.AgentURLForNode; override != nil {
		if url := override(node); url != "" {
			return url, nil
		}
	}
	if d.endpoints == nil {
		d.load(ctx)
	}
	if d.listErr != nil {
		return "", d.listErr
	}
	if endpoint := d.endpoints[node]; endpoint != "" {
		return endpoint, nil
	}
	return "", fmt.Errorf("no unique running etrace-agent on node %q", node)
}
