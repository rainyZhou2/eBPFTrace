package fleet_test

import (
	"context"
	"testing"
	"time"

	fleet "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/controller"
	batch "k8s.io/api/batch/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func migrationConfig() *core.ConfigMap {
	return &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "etrace-migrate", Namespace: "etrace"}, Data: map[string]string{"migrate.yaml": "storage:\n  driver: clickhouse\n  options:\n    addrs: [clickhouse:9000]\n    username: \"${CLICKHOUSE_USER}\"\n    password: \"${CLICKHOUSE_PASSWORD}\"\n"}}
}
func migrationCredentials() *core.Secret {
	return &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: "etrace-clickhouse", Namespace: "etrace"}, Data: map[string][]byte{"clickhouse-user": []byte("test"), "clickhouse-password": []byte("local")}}
}
func TestMigrationStopsOnInvalidInputsOrFailedJob(t *testing.T) {
	for _, mode := range []string{"config", "credentials", "tls", "changed", "retry", "rollback", "failed", "deadline", "foreign", "deleted", "drift", "pending"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			c := &fleet.ETraceCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "etrace", Name: "etrace", UID: "cluster-1"}, Spec: fleet.ETraceClusterSpec{ImageRepository: "test", Version: "v2"}}
			cm, credentials := migrationConfig(), migrationCredentials()
			if mode == "tls" {
				c.Spec.Migration.CASecret = "missing"
			}
			if mode == "config" {
				cm.Data = nil
			}
			if mode == "credentials" {
				credentials.Data = nil
			}
			cli := fake.NewClientBuilder().WithScheme(testScheme(t)).WithStatusSubresource(c, &batch.Job{}).WithObjects(c, cm, credentials).Build()
			r := controller.ETraceClusterReconciler{Client: cli}
			key := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: c.Namespace, Name: c.Name}}
			reconcile := func() {
				t.Helper()
				if _, err := r.Reconcile(ctx, key); err != nil {
					t.Fatal(err)
				}
				if err := cli.Get(ctx, key.NamespacedName, c); err != nil {
					t.Fatal(err)
				}
			}
			reconcile()
			if mode != "config" && mode != "credentials" && mode != "tls" {
				var job batch.Job
				if err := cli.Get(ctx, types.NamespacedName{Name: c.Status.MigrationJobName, Namespace: c.Namespace}, &job); err != nil {
					t.Fatal(err)
				}
				var err error
				switch mode {
				case "retry":
					c.Spec.Migration.Attempt++
					err = cli.Update(ctx, c)
				case "rollback":
					c.Spec.Rollback.TargetVersion = "v1"
					err = cli.Update(ctx, c)
				case "changed":
					job.Spec.Template.Spec.Containers[0].Args = nil
					err = cli.Update(ctx, &job)
				case "failed":
					job.Status.Conditions = []batch.JobCondition{{Type: batch.JobFailed, Status: core.ConditionTrue}}
					err = cli.Status().Update(ctx, &job)
				case "deadline":
					job.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour))
					err = cli.Update(ctx, &job)
				case "foreign":
					job.OwnerReferences[0].UID = "other"
					err = cli.Update(ctx, &job)
				case "deleted":
					err = cli.Delete(ctx, &job)
				case "drift":
					cm.Data["migrate.yaml"] += "\n"
					err = cli.Update(ctx, cm)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			reconcile()
			reconcile()
			want := fleet.ClusterPhaseFailed
			if mode == "pending" || mode == "retry" || mode == "rollback" {
				want = fleet.ClusterPhaseMigratingSchema
			}
			if c.Status.Phase != want || c.Status.Message == "" {
				t.Fatalf("phase=%s message=%s", c.Status.Phase, c.Status.Message)
			}
			var jobs batch.JobList
			if err := cli.List(ctx, &jobs); err != nil || len(jobs.Items) > 1 || (mode == "deleted" && len(jobs.Items) != 0) {
				t.Fatal("unexpected repeated migration")
			}
		})
	}
}
