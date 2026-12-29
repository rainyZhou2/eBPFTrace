package fleet_test

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	admissionregv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	sigsyaml "sigs.k8s.io/yaml"
)

func chartPath(t *testing.T) string {
	t.Helper()
	abs, err := filepath.Abs("../../charts/etrace")
	if err != nil {
		t.Fatalf("resolve chart path: %v", err)
	}
	return abs
}

func renderChart(t *testing.T, overrides map[string]interface{}) ([]unstructured.Unstructured, error) {
	t.Helper()
	ch, err := loader.Load(chartPath(t))
	if err != nil {
		return nil, err
	}
	vals, err := chartutil.CoalesceValues(ch, overrides)
	if err != nil {
		return nil, err
	}
	if len(ch.Schema) > 0 {
		if err := chartutil.ValidateAgainstSingleSchema(vals, ch.Schema); err != nil {
			return nil, err
		}
	}
	opts := chartutil.ReleaseOptions{
		Name:      "etrace",
		Namespace: "etrace",
		Revision:  1,
		IsInstall: true,
	}
	valuesToRender, err := chartutil.ToRenderValues(ch, vals, opts, nil)
	if err != nil {
		return nil, err
	}
	rendered, err := engine.Render(ch, valuesToRender)
	if err != nil {
		return nil, err
	}

	var objs []unstructured.Unstructured
	for file, content := range rendered {
		if strings.HasSuffix(file, "NOTES.txt") || strings.HasSuffix(file, ".tpl") {
			continue
		}
		dec := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(content), 4096)
		for {
			var raw map[string]interface{}
			err := dec.Decode(&raw)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("decode YAML in %s: %v\n---\n%s", file, err, content)
			}
			if len(raw) == 0 {
				continue
			}
			u := unstructured.Unstructured{Object: raw}
			strictCheckTypedK8sObject(t, file, u)
			objs = append(objs, u)
		}
	}
	return objs, nil
}

// strictCheckTypedK8sObject enforces strict schema validation (equivalent to kubeconform -strict)
// on all core Kubernetes resources by round-tripping through json.Decoder.DisallowUnknownFields().
func strictCheckTypedK8sObject(t *testing.T, file string, u unstructured.Unstructured) {
	t.Helper()
	data, err := json.Marshal(u.Object)
	if err != nil {
		t.Fatalf("%s: marshal json: %v", file, err)
	}
	checkStrict := func(dst interface{}) {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields()
		if err := dec.Decode(dst); err != nil {
			t.Fatalf("%s (%s/%s): strict schema violation: %v", file, u.GetKind(), u.GetName(), err)
		}
	}

	switch u.GroupVersionKind().GroupKind().String() {
	case "ConfigMap":
		checkStrict(&corev1.ConfigMap{})
		// Also validate embedded YAML configs inside ConfigMaps!
		if dataMap, ok, _ := unstructured.NestedStringMap(u.Object, "data"); ok {
			for k, v := range dataMap {
				if strings.HasSuffix(k, ".yaml") {
					var parsed map[string]interface{}
					if err := sigsyaml.Unmarshal([]byte(v), &parsed); err != nil {
						t.Fatalf("%s: embedded config %s is invalid YAML: %v\n%s", file, k, err, v)
					}
				}
			}
		}
	case "Secret":
		checkStrict(&corev1.Secret{})
	case "Service":
		checkStrict(&corev1.Service{})
	case "ServiceAccount":
		checkStrict(&corev1.ServiceAccount{})
	case "Deployment.apps":
		checkStrict(&appsv1.Deployment{})
	case "DaemonSet.apps":
		checkStrict(&appsv1.DaemonSet{})
	case "StatefulSet.apps":
		checkStrict(&appsv1.StatefulSet{})
	case "Job.batch":
		checkStrict(&batchv1.Job{})
	case "PodDisruptionBudget.policy":
		checkStrict(&policyv1.PodDisruptionBudget{})
	case "HorizontalPodAutoscaler.autoscaling":
		checkStrict(&autoscalingv2.HorizontalPodAutoscaler{})
	case "Role.rbac.authorization.k8s.io":
		checkStrict(&rbacv1.Role{})
	case "RoleBinding.rbac.authorization.k8s.io":
		checkStrict(&rbacv1.RoleBinding{})
	case "ClusterRole.rbac.authorization.k8s.io":
		checkStrict(&rbacv1.ClusterRole{})
	case "ClusterRoleBinding.rbac.authorization.k8s.io":
		checkStrict(&rbacv1.ClusterRoleBinding{})
	case "CustomResourceDefinition.apiextensions.k8s.io":
		checkStrict(&apiextensionsv1.CustomResourceDefinition{})
	case "MutatingWebhookConfiguration.admissionregistration.k8s.io":
		checkStrict(&admissionregv1.MutatingWebhookConfiguration{})
	}
}

func TestOperatorCRDsAndManifestsStrict(t *testing.T) {
	for _, rel := range []string{"../../deploy/fleet/manifests/crds.yaml", "../../deploy/fleet/manifests/operator.yaml"} {
		rawBytes, err := os.ReadFile(rel)
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		dec := k8syaml.NewYAMLOrJSONDecoder(bytes.NewReader(rawBytes), 4096)
		count := 0
		for {
			var obj map[string]interface{}
			err := dec.Decode(&obj)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("decode %s: %v", rel, err)
			}
			if len(obj) == 0 {
				continue
			}
			strictCheckTypedK8sObject(t, rel, unstructured.Unstructured{Object: obj})
			count++
		}
		if count == 0 {
			t.Fatalf("expected objects in %s", rel)
		}
	}
}

func TestHelmChartLintStrict(t *testing.T) {
	linter := action.NewLint()
	linter.Strict = true
	res := linter.Run([]string{chartPath(t)}, nil)
	for _, msg := range res.Messages {
		t.Logf("helm lint: %s", msg)
	}
	if len(res.Errors) > 0 {
		t.Fatalf("helm lint --strict failed with %d errors: %v", len(res.Errors), res.Errors)
	}
}

func TestHelmChartSecurityBaselineAndFailClosed(t *testing.T) {
	// Default medium tier: mTLS + cert-manager ON, zero allow_insecure: true.
	objs, err := renderChart(t, nil)
	if err != nil {
		t.Fatalf("render default chart: %v", err)
	}
	certs := 0
	for _, o := range objs {
		if o.GetKind() == "Certificate" {
			certs++
		}
		if o.GetKind() == "ConfigMap" {
			data, _, _ := unstructured.NestedStringMap(o.Object, "data")
			for k, v := range data {
				if strings.Contains(v, "allow_insecure: true") {
					t.Fatalf("default security baseline leaked allow_insecure: true in %s/%s", o.GetName(), k)
				}
			}
		}
	}
	if certs != 4 { // root CA + collector + query + agent
		t.Fatalf("expected 4 cert-manager Certificates by default, got %d", certs)
	}

	// Disabling TLS without allowInsecure=true MUST fail closed!
	_, err = renderChart(t, map[string]interface{}{
		"tls": map[string]interface{}{
			"enabled":       false,
			"allowInsecure": false,
		},
	})
	if err == nil {
		t.Fatalf("expected fail-closed template error when tls.enabled=false and tls.allowInsecure=false")
	}

	// Schema must reject invalid clusterTier values.
	_, err = renderChart(t, map[string]interface{}{
		"global": map[string]interface{}{
			"clusterTier": "xlarge-invalid",
		},
	})
	if err == nil {
		t.Fatalf("expected JSON schema error for invalid global.clusterTier")
	}
}

func TestFleetRejectsExporterWithoutFactTransport(t *testing.T) {
	agent := map[string]interface{}{"exporter": map[string]interface{}{"driver": "otlp"}}
	if _, err := renderChart(t, map[string]interface{}{"agent": agent}); err == nil {
		t.Fatal("dynamic sessions require the fact transport")
	}
	agent["control"] = map[string]interface{}{"enabled": false}
	if _, err := renderChart(t, map[string]interface{}{"agent": agent}); err != nil {
		t.Fatal(err)
	}
}

func TestHelmChartTiersLeaseAutoWiringAndObservability(t *testing.T) {
	// 1. Small tier: graphWorker replicas=1 -> no Lease Role, lease.k8s_enabled: false, no HPA/PDB.
	smallObjs, err := renderChart(t, map[string]interface{}{
		"global": map[string]interface{}{"clusterTier": "small"},
	})
	if err != nil {
		t.Fatalf("render small tier: %v", err)
	}
	for _, o := range smallObjs {
		if o.GetKind() == "HorizontalPodAutoscaler" || o.GetKind() == "PodDisruptionBudget" {
			t.Fatalf("small tier should not render %s/%s", o.GetKind(), o.GetName())
		}
		if o.GetKind() == "Role" && strings.Contains(o.GetName(), "graph-worker") {
			t.Fatalf("small tier single-replica graph-worker should not render Lease Role")
		}
		if o.GetKind() == "ConfigMap" && strings.HasSuffix(o.GetName(), "graph-worker") {
			cfg, _, _ := unstructured.NestedString(o.Object, "data", "graph-worker.yaml")
			if !strings.Contains(cfg, "k8s_enabled: false") {
				t.Fatalf("expected k8s_enabled: false in small tier, got:\n%s", cfg)
			}
		}
	}

	// 2. Large tier + existingSecret + observability + migrationJob:
	//    graphWorker replicas=3 -> Lease Role + lease.k8s_enabled: true, ServiceMonitors, PrometheusRule, Grafana ConfigMap.
	largeObjs, err := renderChart(t, map[string]interface{}{
		"global": map[string]interface{}{"clusterTier": "large"},
		"auth":   map[string]interface{}{"existingSecret": "vault-etrace-auth"},
		"clickhouse": map[string]interface{}{
			"existingSecret": "vault-etrace-ch",
			"migrationJob":   map[string]interface{}{"enabled": true},
		},
		"observability": map[string]interface{}{
			"serviceMonitor":   map[string]interface{}{"enabled": true},
			"prometheusRule":   map[string]interface{}{"enabled": true},
			"grafanaDashboard": map[string]interface{}{"enabled": true},
		},
	})
	if err != nil {
		t.Fatalf("render large tier: %v", err)
	}

	counts := map[string]int{}
	hasLeaseRole := false
	hasKernelPreflight := false
	for _, o := range largeObjs {
		counts[o.GetKind()]++
		if o.GetKind() == "Secret" {
			t.Fatalf("existingSecret set for auth and clickhouse, unexpected Secret %s rendered", o.GetName())
		}
		if o.GetKind() == "Role" && strings.Contains(o.GetName(), "graph-worker-lease") {
			hasLeaseRole = true
		}
		if o.GetKind() == "ConfigMap" && strings.HasSuffix(o.GetName(), "graph-worker") {
			cfg, _, _ := unstructured.NestedString(o.Object, "data", "graph-worker.yaml")
			if !strings.Contains(cfg, "k8s_enabled: true") {
				t.Fatalf("expected k8s_enabled: true in large tier, got:\n%s", cfg)
			}
		}
		if o.GetKind() == "DaemonSet" {
			var ds appsv1.DaemonSet
			raw, _ := json.Marshal(o.Object)
			_ = json.Unmarshal(raw, &ds)
			for _, ic := range ds.Spec.Template.Spec.InitContainers {
				if ic.Name == "kernel-preflight" {
					hasKernelPreflight = true
				}
			}
		}
	}
	if !hasLeaseRole {
		t.Fatalf("expected coordination.k8s.io/leases Role for multi-replica graphWorker")
	}
	if !hasKernelPreflight {
		t.Fatalf("expected kernel-preflight InitContainer on Agent DaemonSet")
	}
	if counts["ServiceMonitor"] != 4 {
		t.Fatalf("expected 4 ServiceMonitors, got %d", counts["ServiceMonitor"])
	}
	if counts["PrometheusRule"] != 1 {
		t.Fatalf("expected 1 PrometheusRule, got %d", counts["PrometheusRule"])
	}
	if counts["Job"] != 1 {
		t.Fatalf("expected 1 pre-upgrade ClickHouse migration Job, got %d", counts["Job"])
	}
	if counts["HorizontalPodAutoscaler"] != 2 {
		t.Fatalf("expected 2 HPAs (collector + query) in large tier, got %d", counts["HorizontalPodAutoscaler"])
	}
	if counts["PodDisruptionBudget"] != 3 {
		t.Fatalf("expected 3 PDBs (collector + query + graph-worker) in large tier, got %d", counts["PodDisruptionBudget"])
	}
}

func TestHelmScopedCollectorGrants(t *testing.T) {
	policy := map[string]interface{}{
		"evidenceGrants": []interface{}{
			map[string]interface{}{"host": "node", "job": "training", "provider": "etrace-linux", "secretName": "agent-auth", "secretKey": "token"},
			map[string]interface{}{"host": "node", "job": "training", "provider": "etrace-device-coverage", "secretName": "attestor-auth", "secretKey": "token"},
		},
	}
	values := map[string]interface{}{"causality": policy}
	if _, err := renderChart(t, values); err == nil {
		t.Fatal("Linux grants must use a shared budget service account")
	}
	policy["planServiceAccount"] = "plan-budget"
	objects, err := renderChart(t, values)
	if err != nil {
		t.Fatal(err)
	}
	for _, object := range objects {
		if object.GetKind() == "ConfigMap" {
			data, ok, _ := unstructured.NestedString(object.Object, "data", "collector.yaml")
			if !ok {
				continue
			}
			for _, expected := range []string{"plan_k8s_enabled: true", "evidence_grants:", "token: \"${ETRACE_FACT_TOKEN_0}\"", "coverage_tokens: [\"${ETRACE_FACT_TOKEN_1}\"]"} {
				if !strings.Contains(data, expected) {
					t.Fatalf("missing %s in %s", expected, data)
				}
			}
			return
		}
	}
	t.Fatal("collector configuration missing")
}

func mountedConfigs(t *testing.T) (string, string) {
	t.Helper()
	objects, err := renderChart(t, map[string]interface{}{
		"clickhouse": map[string]interface{}{
			"addresses":    []interface{}{"localhost:9440"},
			"tlsCASecret":  "db-ca",
			"migrationJob": map[string]interface{}{"managedByOperator": true},
		},
		"query": map[string]interface{}{"scopedTokenSecrets": []interface{}{"job-one", "job-two"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var migration, query string
	found := map[string]bool{}
	for _, o := range objects {
		if o.GetKind() == "Job" {
			t.Fatal("Helm must not start an Operator-owned migration")
		}
		if o.GetKind() == "Deployment" && o.GetName() == "etrace-query" {
			var dep appsv1.Deployment
			if err := sigsyaml.Unmarshal(mustJSON(t, o.Object), &dep); err != nil {
				t.Fatal(err)
			}
			for _, volume := range dep.Spec.Template.Spec.Volumes {
				if volume.Name != "scopes" {
					continue
				}
				proj := volume.Projected
				if proj == nil || proj.DefaultMode == nil || *proj.DefaultMode != 0440 || len(proj.Sources) != 2 ||
					proj.Sources[0].Secret.Name != "job-one" || proj.Sources[1].Secret.Name != "job-two" ||
					proj.Sources[1].Secret.Items[0].Key != "scoped-tokens.yaml" || proj.Sources[1].Secret.Items[0].Path != "1.yaml" {
					t.Fatal("scoped token projections")
				}
				found["scopes"] = true
			}
		}
		if o.GetKind() != "ConfigMap" {
			continue
		}
		data, _, _ := unstructured.NestedStringMap(o.Object, "data")
		for name, body := range data {
			switch name {
			case "migrate.yaml":
				if len(o.GetAnnotations()) != 0 || o.GetName() != "etrace-migrate" {
					t.Fatal("not a persistent migration ConfigMap")
				}
				migration = body
			case "query.yaml":
				query = body
				if !strings.Contains(body, "/etc/etrace/scopes/1.yaml") {
					t.Fatal("missing Query scope path")
				}
				fallthrough
			case "collector.yaml", "graph-worker.yaml":
				if !strings.Contains(body, "auto_migrate: false") || !strings.Contains(body, "tls_ca_file: /etc/etrace/clickhouse/ca.crt") {
					t.Fatalf("wrong migration owner or TLS in %s", name)
				}
				found[name] = true
			}
		}
	}
	if migration == "" || len(found) != 4 {
		t.Fatalf("missing operator inputs: %v", found)
	}
	return migration, query
}

func mustJSON(t *testing.T, obj any) []byte {
	t.Helper()
	data, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestFleetMountsAndSingleMigrationOwner(t *testing.T) {
	mountedConfigs(t)
	for _, invalid := range []map[string]interface{}{
		{"tls": map[string]interface{}{"enabled": false, "allowInsecure": true}},
		{"clickhouse": map[string]interface{}{"migrationJob": map[string]interface{}{"enabled": true}}},
		{"clickhouse": map[string]interface{}{"existingSecret": "db", "migrationJob": map[string]interface{}{"enabled": true, "managedByOperator": true}}},
		{"query": map[string]interface{}{"scopedTokenSecrets": []interface{}{"job", "job"}}},
		{"query": map[string]interface{}{"scopedTokenSecrets": []interface{}{"../secret"}}},
	} {
		if _, err := renderChart(t, invalid); err == nil {
			t.Fatalf("unsafe configuration accepted: %v", invalid)
		}
	}
}
