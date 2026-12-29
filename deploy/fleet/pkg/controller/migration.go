package controller

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"time"

	fleet "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	batch "k8s.io/api/batch/v1"
	core "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/yaml"
)

func migrationJob(c *fleet.ETraceCluster, image, name, config string, settings fleet.MigrationSpec) batch.Job {
	input := func(env, key string) core.EnvVar {
		return core.EnvVar{Name: env, ValueFrom: &core.EnvVarSource{SecretKeyRef: &core.SecretKeySelector{
			LocalObjectReference: core.LocalObjectReference{Name: settings.CredentialsSecret}, Key: key,
		}}}
	}
	container := core.Container{
		Name: "migrate", Image: image, Command: []string{"/usr/local/bin/etrace", "migrate", "-config", "/etc/etrace/migrate.yaml"},
		Args: []string{"-config-sha256", fmt.Sprintf("%x", sha256.Sum256([]byte(config)))},
		Env:  []core.EnvVar{input("CLICKHOUSE_USER", "clickhouse-user"), input("CLICKHOUSE_PASSWORD", "clickhouse-password")},
		SecurityContext: &core.SecurityContext{RunAsNonRoot: ptr.To(true), RunAsUser: ptr.To(int64(65532)),
			AllowPrivilegeEscalation: ptr.To(false), ReadOnlyRootFilesystem: ptr.To(true),
			Capabilities: &core.Capabilities{Drop: []core.Capability{"ALL"}}},
		VolumeMounts: []core.VolumeMount{{Name: "config", MountPath: "/etc/etrace", ReadOnly: true}},
	}
	volumes := []core.Volume{{Name: "config", VolumeSource: core.VolumeSource{ConfigMap: &core.ConfigMapVolumeSource{
		LocalObjectReference: core.LocalObjectReference{Name: settings.ConfigMap},
		Items:                []core.KeyToPath{{Key: "migrate.yaml", Path: "migrate.yaml"}},
	}}}}
	if settings.CASecret != "" {
		volumes = append(volumes, core.Volume{Name: "ca", VolumeSource: core.VolumeSource{Secret: &core.SecretVolumeSource{
			SecretName: settings.CASecret, Items: []core.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}},
		}}})
		container.VolumeMounts = append(container.VolumeMounts, core.VolumeMount{Name: "ca", MountPath: "/etc/etrace/clickhouse", ReadOnly: true})
	}
	owner := metav1.NewControllerRef(c, fleet.GroupVersion.WithKind("ETraceCluster"))
	owner.BlockOwnerDeletion = nil
	return batch.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.Namespace,
			Labels:          map[string]string{"app.kubernetes.io/managed-by": "etrace-operator"},
			Annotations:     map[string]string{"etrace.io/migration-input": shortDigest(fmt.Sprintf("%q/%#v/%q", image, settings, config))},
			OwnerReferences: []metav1.OwnerReference{*owner}},
		Spec: batch.JobSpec{BackoffLimit: ptr.To(int32(0)), ActiveDeadlineSeconds: &settings.TimeoutSeconds,
			Template: core.PodTemplateSpec{Spec: core.PodSpec{
				AutomountServiceAccountToken: ptr.To(false), RestartPolicy: core.RestartPolicyNever,
				Volumes: volumes, Containers: []core.Container{container},
			}}},
	}
}

func (r *ETraceClusterReconciler) migrate(ctx context.Context, c *fleet.ETraceCluster, image string) (bool, ctrl.Result, error) {
	settings := c.Spec.Migration
	prefix := r.prefix(c)
	if settings.ConfigMap == "" {
		settings.ConfigMap = prefix + "-migrate"
	}
	if settings.CredentialsSecret == "" {
		settings.CredentialsSecret = prefix + "-clickhouse"
	}
	if settings.TimeoutSeconds == 0 {
		settings.TimeoutSeconds = 600
	}
	name := prefix + "-migrate-" + shortDigest(fmt.Sprintf("%s/%s/%d", c.UID, image, settings.Attempt))
	key := func(n string) types.NamespacedName { return types.NamespacedName{Namespace: c.Namespace, Name: n} }
	pending := ctrl.Result{RequeueAfter: 3 * time.Second}
	fail := func(msg string) (bool, ctrl.Result, error) {
		return false, ctrl.Result{}, r.updateStatus(ctx, c, fleet.ClusterPhaseFailed, msg)
	}
	if settings.TimeoutSeconds < 30 || settings.TimeoutSeconds > 3600 || settings.Attempt < 0 {
		return fail("invalid migration timeout or attempt")
	}
	var cm core.ConfigMap
	if err := r.Client.Get(ctx, key(settings.ConfigMap), &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return fail("migration ConfigMap missing")
		}
		return false, ctrl.Result{}, err
	}
	config := cm.Data["migrate.yaml"]
	if strings.TrimSpace(config) == "" {
		return fail("migration ConfigMap requires migrate.yaml")
	}
	var spec struct {
		Storage struct {
			Driver  string
			Options struct {
				Addrs              []string
				Username, Password string
				CA                 string `json:"tls_ca_file"`
			}
		}
	}
	if err := yaml.Unmarshal([]byte(config), &spec); err != nil || spec.Storage.Driver != "clickhouse" ||
		len(spec.Storage.Options.Addrs) == 0 || spec.Storage.Options.Username != "${CLICKHOUSE_USER}" || spec.Storage.Options.Password != "${CLICKHOUSE_PASSWORD}" {
		return fail("migration requires ClickHouse addresses and credential environment references")
	}
	expectedCA := ""
	if settings.CASecret != "" {
		expectedCA = "/etc/etrace/clickhouse/ca.crt"
		var ca core.Secret
		if err := r.Client.Get(ctx, key(settings.CASecret), &ca); err != nil && !apierrors.IsNotFound(err) {
			return false, ctrl.Result{}, err
		}
		if len(ca.Data["ca.crt"]) == 0 {
			return fail("migration TLS Secret missing ca.crt")
		}
	}
	if spec.Storage.Options.CA != expectedCA {
		return fail("migration TLS configuration and caSecret disagree")
	}
	var secret core.Secret
	if err := r.Client.Get(ctx, key(settings.CredentialsSecret), &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return fail("migration credentials Secret missing")
		}
		return false, ctrl.Result{}, err
	}
	if len(secret.Data["clickhouse-user"]) == 0 || len(secret.Data["clickhouse-password"]) == 0 {
		return fail("incomplete migration credentials")
	}
	desired := migrationJob(c, image, name, config, settings)
	command := desired.Spec.Template.Spec.Containers[0].Command
	if len(c.Spec.MigrationCommand) > 0 && !slices.Equal(c.Spec.MigrationCommand, command) {
		return fail("migrationCommand must invoke the one-shot migrate command")
	}
	var job batch.Job
	err := r.Client.Get(ctx, key(name), &job)
	if apierrors.IsNotFound(err) {
		if busy, err := r.previousMigrationActive(ctx, c); err != nil {
			return false, ctrl.Result{}, err
		} else if busy {
			return false, pending, r.updateStatus(ctx, c, fleet.ClusterPhaseMigratingSchema, "waiting for prior migration to terminate")
		}
		if c.Status.MigrationJobName == name {
			return fail("migration Job disappeared, verify schema and increment migration.attempt")
		}
		if err := r.Client.Create(ctx, &desired); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return false, pending, nil
			}
			return false, ctrl.Result{}, err
		}
		c.Status.MigrationJobName = name
		c.Status.CanaryStepIndex = 0
		return false, pending, r.updateStatus(ctx, c, fleet.ClusterPhaseMigratingSchema, "running migration "+name)
	}
	if err != nil {
		return false, ctrl.Result{}, err
	}
	containers := job.Spec.Template.Spec.Containers
	owner := metav1.GetControllerOf(&job)
	const input = "etrace.io/migration-input"
	if owner == nil || owner.UID != c.UID || owner.Name != c.Name || owner.Kind != "ETraceCluster" ||
		job.Annotations[input] != desired.Annotations[input] || !job.DeletionTimestamp.IsZero() ||
		!apiequality.Semantic.DeepDerivative(desired.Spec.Template.Spec, job.Spec.Template.Spec) ||
		ptr.Deref(job.Spec.BackoffLimit, -1) != 0 || len(job.Spec.Template.Spec.InitContainers) > 0 ||
		len(containers) != 1 || containers[0].Image != image || !slices.Equal(containers[0].Command, command) ||
		!slices.Equal(containers[0].Args, desired.Spec.Template.Spec.Containers[0].Args) || ptr.Deref(job.Spec.ActiveDeadlineSeconds, 0) != settings.TimeoutSeconds {
		return fail("migration Job owner or inputs changed, verify schema and increment migration.attempt")
	}
	c.Status.MigrationJobName = name
	complete := false
	for _, cond := range job.Status.Conditions {
		if cond.Status != core.ConditionTrue {
			continue
		}
		switch cond.Type {
		case batch.JobFailed, batch.JobFailureTarget:
			return fail("migration failed, inspect Job " + name + " before a new attempt")
		case batch.JobComplete:
			complete = true
		}
	}
	if complete && job.Status.Succeeded == 1 && job.Status.Active == 0 {
		return true, ctrl.Result{}, nil
	}
	if !job.CreationTimestamp.IsZero() && time.Since(job.CreationTimestamp.Time) > time.Duration(settings.TimeoutSeconds)*time.Second {
		return fail("migration deadline exceeded, inspect Job " + name)
	}
	return false, pending, r.updateStatus(ctx, c, fleet.ClusterPhaseMigratingSchema, "running migration "+name)
}

func (r *ETraceClusterReconciler) previousMigrationActive(ctx context.Context, c *fleet.ETraceCluster) (bool, error) {
	if c.Status.MigrationJobName == "" {
		return false, nil
	}
	var job batch.Job
	key := types.NamespacedName{Namespace: c.Namespace, Name: c.Status.MigrationJobName}
	if err := r.Client.Get(ctx, key, &job); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	for _, cond := range job.Status.Conditions {
		if (cond.Type == batch.JobComplete || cond.Type == batch.JobFailed) && cond.Status == core.ConditionTrue && job.Status.Active == 0 {
			return false, nil
		}
	}
	return true, nil
}
