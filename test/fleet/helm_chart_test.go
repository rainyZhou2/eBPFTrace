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

func TestHelmFactAdmissionBudgets(t *testing.T) {
	objects, err := renderChart(t, map[string]interface{}{
		"global": map[string]interface{}{"clusterTier": "large"},
		"agent": map[string]interface{}{"control": map[string]interface{}{
			"sessionBudget":   map[string]interface{}{"events_per_second": 7500},
			"sdkReceiveBatch": 8,
			"batch":           map[string]interface{}{"max_events": 512, "max_bytes": 262144, "max_delay": "50ms"},
		}},
		"collector": map[string]interface{}{
			"maxJobInflight": 3,
			"jobQuota":       map[string]interface{}{"events_per_second": 8000, "burst_events": 4096},
			"tenantQuota":    map[string]interface{}{"bytes_per_second": 16000000, "burst_bytes": 8388608},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string][]string{
		"agent.yaml": {"default_cluster_tier: \"large\"", "sdk_receive_batch: 8", `session_budget: {"events_per_second":7500}`,
			`batch: {"max_bytes":262144,"max_delay":"50ms","max_events":512}`},
		"collector.yaml": {"max_job_inflight: 3", `job_quota: {"burst_events":4096,"events_per_second":8000}`, `tenant_quota: {"burst_bytes":8388608,"bytes_per_second":16000000}`},
	}
	for _, object := range objects {
		if object.GetKind() != "ConfigMap" {
			continue
		}
		for name, fragments := range expected {
			data, found, _ := unstructured.NestedString(object.Object, "data", name)
			if !found {
				continue
			}
			for _, fragment := range fragments {
				if !strings.Contains(data, fragment) {
					t.Fatalf("missing %s in %s", fragment, name)
				}
			}
			delete(expected, name)
		}
	}
	if len(expected) != 0 {
		t.Fatalf("missing chart configuration for %v", expected)
	}
}

func TestPartitionWorkerRequiresLeasesAndPinnedRoute(t *testing.T) {
	route := map[string]interface{}{"shards": 4, "clusterUID": "west-2", "routingEpoch": 3, "publish": true, "largeWindows": true}
	worker := map[string]interface{}{"partition": route, "replicas": 2}
	overrides := map[string]interface{}{
		"graphWorker": worker,
		"auth":        map[string]interface{}{"existingSecret": "vault-auth"},
		"clickhouse":  map[string]interface{}{"existingSecret": "vault-ch"},
	}
	if _, err := renderChart(t, overrides); err == nil || !strings.Contains(err.Error(), "staged results") {
		t.Fatalf("unsafe route accepted or wrong error %v", err)
	}
	worker["stageResults"] = true
	worker["taskTimeoutSeconds"] = 601
	if _, err := renderChart(t, overrides); err == nil || !strings.Contains(err.Error(), "taskTimeoutSeconds") {
		t.Fatalf("invalid worker timeout accepted %v", err)
	}
	worker["taskTimeoutSeconds"] = 150
	worker["taskConcurrency"] = 5
	if _, err := renderChart(t, overrides); err == nil || !strings.Contains(err.Error(), "taskConcurrency") {
		t.Fatalf("invalid worker concurrency accepted %v", err)
	}
	worker["taskConcurrency"] = 4
	objects, err := renderChart(t, overrides)
	if err != nil {
		t.Fatal(err)
	}
	for _, object := range objects {
		config, ok, _ := unstructured.NestedString(object.Object, "data", "graph-worker.yaml")
		if !ok {
			continue
		}
		for _, key := range []string{"task_timeout: 150s", "task_concurrency: 4", "stage_results: true", "partition_shards: 4", "partition_routing_epoch: 3", "partition_publish: true", "partition_large_windows: true", "k8s_namespace: \"etrace\""} {
			if !strings.Contains(config, key) {
				t.Fatalf("missing %s", key)
			}
		}
		return
	}
	t.Fatal("missing graph worker configuration")
}

func TestWorkerDevicePagesAndCostScheduling(t *testing.T) {
	worker := map[string]interface{}{}
	overrides := map[string]interface{}{
		"graphWorker": worker,
		"auth":        map[string]interface{}{"existingSecret": "vault-auth"},
		"clickhouse":  map[string]interface{}{"existingSecret": "vault-ch"},
	}
	render := func() (string, corev1.PodTemplateSpec) {
		t.Helper()
		objs, err := renderChart(t, overrides)
		if err != nil {
			t.Fatal(err)
		}
		var cfg string
		var template corev1.PodTemplateSpec
		for _, obj := range objs {
			if data, ok, _ := unstructured.NestedString(obj.Object, "data", "graph-worker.yaml"); ok {
				cfg = data
			}
			if obj.GetKind() == "StatefulSet" && strings.HasSuffix(obj.GetName(), "-graph-worker") {
				var set appsv1.StatefulSet
				data, err := obj.MarshalJSON()
				if err != nil || json.Unmarshal(data, &set) != nil {
					t.Fatal("cannot decode graph worker StatefulSet")
				}
				template = set.Spec.Template
			}
		}
		if cfg == "" || template.Annotations["checksum/config"] == "" {
			t.Fatal("missing graph worker config or checksum")
		}
		return cfg, template
	}
	cfg, _ := render()
	for _, key := range []string{"partition_device_pages:", "device_inventory_dir:", "cost_scheduling:", "worker_jobs:"} {
		if strings.Contains(cfg, key) {
			t.Fatalf("unexpected default key %s", key)
		}
	}
	worker["partition"] = map[string]interface{}{"devicePages": true}
	if _, err := renderChart(t, overrides); err == nil || !strings.Contains(err.Error(), "inventoryClaim") {
		t.Fatalf("missing inventory source accepted %v", err)
	}
	worker["inventoryClaim"] = "owned-inventory"
	worker["workerJobs"] = []interface{}{"job-a", "job-b"}
	_, unweighted := render()
	cost := map[string]interface{}{"enabled": true, "capacity": 4, "weights": []interface{}{map[string]interface{}{"job": "job-a", "weight": 2}}}
	worker["costScheduling"] = cost
	if _, err := renderChart(t, overrides); err == nil || !strings.Contains(err.Error(), "batchLimit") {
		t.Fatalf("incompatible batch size accepted %v", err)
	}
	worker["batchLimit"] = 4
	cfg, pod := render()
	if pod.Annotations["checksum/config"] == unweighted.Annotations["checksum/config"] {
		t.Fatal("cost scheduling configuration did not trigger rollout")
	}
	for _, key := range []string{"partition_device_pages: true", "device_inventory_dir: /var/lib/etrace/inventory", "batch_limit: 4", "cost_scheduling:", "capacity: 4", "read_bytes_per_unit: 1048576", "cpu_us_per_unit: 10000", `weights: [{"job":"job-a","weight":2}]`, `worker_jobs: ["job-a","job-b"]`} {
		if !strings.Contains(cfg, key) {
			t.Fatalf("missing %s", key)
		}
	}
	mounted, attached := false, false
	for _, mount := range pod.Spec.Containers[0].VolumeMounts {
		if mount.Name == "device-inventory" && mount.MountPath == "/var/lib/etrace/inventory" && mount.ReadOnly {
			mounted = true
		}
	}
	for _, volume := range pod.Spec.Volumes {
		if claim := volume.PersistentVolumeClaim; volume.Name == "device-inventory" && claim != nil && claim.ReadOnly && claim.ClaimName == "owned-inventory" {
			attached = true
		}
	}
	if !mounted || !attached {
		t.Fatal("missing read-only device inventory mount")
	}
	cost["weights"] = []interface{}{map[string]interface{}{"job": "job-a", "weight": 65}}
	if _, err := renderChart(t, overrides); err == nil || !strings.Contains(err.Error(), "weight") {
		t.Fatalf("invalid job weight accepted %v", err)
	}
}

func TestStorageCutoverChangesEveryConsumerTemplate(t *testing.T) {
	db := map[string]interface{}{"existingSecret": "vault-ch"}
	collector := map[string]interface{}{}
	values := map[string]interface{}{
		"auth":       map[string]interface{}{"existingSecret": "vault-auth"},
		"clickhouse": db, "collector": collector,
	}
	checksums := func() map[string]string {
		t.Helper()
		objects, err := renderChart(t, values)
		if err != nil {
			t.Fatal(err)
		}
		result := map[string]string{}
		routed := 0
		for _, obj := range objects {
			if routes, enabled := db["liveRoutes"]; enabled && obj.GetKind() == "ConfigMap" {
				for _, filename := range []string{"collector.yaml", "graph-worker.yaml", "query.yaml"} {
					document, ok, _ := unstructured.NestedString(obj.Object, "data", filename)
					if !ok {
						continue
					}
					var cfg map[string]interface{}
					if err := sigsyaml.UnmarshalStrict([]byte(document), &cfg); err != nil {
						t.Fatal(err)
					}
					live, ok, _ := unstructured.NestedSlice(cfg, "storage", "options", "live_routes")
					want, err := json.Marshal(routes)
					if err != nil {
						t.Fatal(err)
					}
					got, err := json.Marshal(live)
					if err != nil || !ok || !bytes.Equal(got, want) {
						t.Fatalf("%s lost storage route precision or flags", filename)
					}
					routed++
				}
			}
			if obj.GetKind() != "Deployment" && obj.GetKind() != "StatefulSet" {
				continue
			}
			if hash, ok, _ := unstructured.NestedString(obj.Object, "spec", "template", "metadata", "annotations", "checksum/storage"); ok {
				result[obj.GetName()] = hash
			}
		}
		if _, enabled := db["liveRoutes"]; enabled && routed != 3 {
			t.Fatalf("routed only %d consumers", routed)
		}
		if len(result) != 3 {
			t.Fatalf("expected three storage consumers, got %v", result)
		}
		return result
	}
	initial := checksums()
	route := map[string]interface{}{"tenant": "a", "job": "hot", "cluster_uid": "c", "epoch": 2, "buckets": 16, "begin_ns": "1760000000000000000", "end_ns": "1761000000000000000", "events_v2_read": true}
	db["liveRoutes"] = []interface{}{route}
	if _, err := renderChart(t, values); err == nil || !strings.Contains(err.Error(), "retainBatchRef") {
		t.Fatalf("missing reverse path accepted %v", err)
	}
	collector["retainBatchRef"] = true
	reads := checksums()
	route["events_v2_write"] = true
	writes := checksums()
	for name, hash := range initial {
		if hash == reads[name] || writes[name] == reads[name] {
			t.Fatalf("%s did not roll on storage cutover", name)
		}
	}
	delete(db, "liveRoutes")
	delete(collector, "retainBatchRef")
	for name, hash := range checksums() {
		if initial[name] != hash {
			t.Fatalf("%s rollback drifted", name)
		}
	}
}

func TestTenantSharesCoverAutoscaling(t *testing.T) {
	collector := map[string]interface{}{"quotaSlots": 5, "retainBatchRef": true, "tenantQuota": map[string]interface{}{"events_per_second": 240000, "burst_events": 240000}}
	opts := map[string]interface{}{
		"global":    map[string]interface{}{"clusterTier": "large"},
		"causality": map[string]interface{}{"planServiceAccount": "plan-budget"},
		"collector": collector,
		"query":     map[string]interface{}{"siteRoutes": []interface{}{map[string]interface{}{"job": "east-1", "cluster_uid": "east", "query_origin": "https://east.example.org", "routing_epoch": 1}}},
	}
	if _, err := renderChart(t, opts); err == nil || !strings.Contains(err.Error(), "HPA maximum") {
		t.Fatalf("HPA capacity not checked %v", err)
	}
	collector["quotaSlots"] = 24
	objs, err := renderChart(t, opts)
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, obj := range objs {
		for key, values := range map[string][]string{"collector.yaml": {"quota_slots: 24", "plan_k8s_enabled: true", "retain_batch_ref: true"}, "query.yaml": {"site_routes:", "east-1"}} {
			if config, ok, _ := unstructured.NestedString(obj.Object, "data", key); ok {
				for _, item := range values {
					if !strings.Contains(config, item) {
						t.Fatalf("missing %s", item)
					}
				}
				found++
			}
		}
	}
	if found != 2 {
		t.Fatal("missing tenant configuration")
	}
}

func TestHelmMultiBindingIdentity(t *testing.T) {
	bindings := map[string]interface{}{"enabled": true}
	preflight := map[string]interface{}{"enabled": false}
	tls := map[string]interface{}{"requireClientCert": true}
	opts := map[string]interface{}{"tls": tls, "agent": map[string]interface{}{"preflight": preflight, "control": map[string]interface{}{"multiBindings": bindings}}}
	if _, err := renderChart(t, opts); err == nil {
		t.Fatal("accepted missing node identities")
	}
	bindings["clusterUID"] = "cluster-a"
	bindings["tenant"] = "lab"
	bindings["nodeUIDConfigMap"] = "safe-node-identities"
	for _, enabled := range []bool{false, true} {
		preflight["enabled"] = enabled
		objs, err := renderChart(t, opts)
		if err != nil {
			t.Fatal(err)
		}
		output := string(mustJSON(t, objs))
		for _, required := range []string{"multi_bindings: true", "node_uid:", "ETRACE_NODE_UID", "safe-node-identities", "/run/etrace-node-ids/$NODE_NAME", "cluster-a", "tenant:"} {
			if !strings.Contains(output, required) {
				t.Errorf("missing %s", required)
			}
		}
	}
	tls["requireClientCert"] = false
	if _, err := renderChart(t, opts); err == nil {
		t.Fatal("accepted non-mTLS control")
	}
}

func TestHelmAgentRecoveryAndPermits(t *testing.T) {
	multi := map[string]interface{}{"enabled": true, "clusterUID": "east", "tenant": "lab", "nodeUIDConfigMap": "node-ids"}
	control := map[string]interface{}{"multiBindings": multi}
	permits := map[string]interface{}{"authority": "ops", "site": "east", "rack": "r1", "domains": []interface{}{"power"}, "topologyVersion": 5}
	agent := map[string]interface{}{"control": control, "planPermits": permits, "recoveryBytesPerSecond": 32768}
	opts := map[string]interface{}{"tls": map[string]interface{}{"requireClientCert": true}, "agent": agent}
	if _, err := renderChart(t, opts); err == nil || !strings.Contains(err.Error(), "hostBudget") {
		t.Fatalf("permits without host budget: %v", err)
	}
	session := map[string]interface{}{"events_per_second": 2000, "export_bytes_per_second": 1048576, "rss_bytes": 536870912, "map_bytes": 268435456, "cpu_millis": 100, "bpf_cpu_millis": 50}
	control["sessionBudget"] = session
	agent["hostBudget"] = map[string]interface{}{
		"capacity": map[string]interface{}{"events_per_second": 100000, "export_bytes_per_second": 8388608, "write_bytes_per_second": 8388608, "rss_bytes": 2147483648, "map_bytes": 1073741824, "cpu_millis": 500, "bpf_cpu_millis": 250},
		"base":     map[string]interface{}{"events_per_second": 50000, "export_bytes_per_second": 4194304, "write_bytes_per_second": 4194304, "rss_bytes": 1073741824, "map_bytes": 536870912, "cpu_millis": 200, "bpf_cpu_millis": 100},
	}
	rendered, err := renderChart(t, opts)
	if err != nil {
		t.Fatal(err)
	}
	output := string(mustJSON(t, rendered))
	for _, key := range []string{"plan_permits:", "recovery_bytes_per_second: 32768", "host_budget:", "topology_version: 5", "/var/lib/etrace/host-budget", "/run/etrace-permits", "/var/lib/etrace-permits"} {
		if !strings.Contains(output, key) {
			t.Errorf("missing %s", key)
		}
	}
	agent["recoveryBytesPerSecond"] = 8388608
	if _, err := renderChart(t, opts); err == nil {
		t.Fatal("replay can starve current traffic")
	}
	agent["recoveryBytesPerSecond"] = 0
	multi["enabled"] = false
	if _, err := renderChart(t, opts); err == nil {
		t.Fatal("accepted unscoped grants")
	}
}
