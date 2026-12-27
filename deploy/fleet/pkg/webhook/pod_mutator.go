package webhook

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"

	fleetv1alpha1 "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

const (
	AnnotationInstrument       = "etrace.io/instrument"
	AnnotationCudaVersion      = "etrace.io/cuda-version"
	AnnotationInstrumentation  = "etrace.io/instrumentation"
	AnnotationInjected         = "etrace.io/injected"
	AnnotationJobID            = "etrace.io/job-id"
	AnnotationMembershipEpoch  = "etrace.io/membership-epoch"
	AnnotationScopedSecretName = "etrace.io/token-secret"

	sdkMountPath = "/var/run/etrace-sdk"
)

var nonJobIDChars = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

type PodMutator struct {
	Client            client.Client
	DefaultSDKImage   string
	DefaultCudaVer    string
	DefaultSocketRoot string
	DefaultClockErrNs int64
}

var _ admission.Defaulter[*corev1.Pod] = (*PodMutator)(nil)

func (m *PodMutator) Default(ctx context.Context, pod *corev1.Pod) error {
	return m.MutatePod(ctx, pod)
}

type capabilities struct {
	nccl  bool
	cupti bool
	otel  bool
}

func parseCapabilities(raw string) (capabilities, bool) {
	var c capabilities
	for _, part := range strings.Split(raw, ",") {
		switch strings.ToLower(strings.TrimSpace(part)) {
		case "nccl":
			c.nccl = true
		case "cupti":
			c.cupti = true
		case "otel":
			c.otel = true
		}
	}
	return c, c.nccl || c.cupti || c.otel
}

func sanitizeIdent(s string, maxLen int) string {
	cleaned := nonJobIDChars.ReplaceAllString(s, "-")
	cleaned = strings.Trim(cleaned, "-._")
	if cleaned == "" {
		cleaned = "job"
	}
	if len(cleaned) > maxLen {
		cleaned = strings.Trim(cleaned[:maxLen], "-._")
	}
	return cleaned
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:6])
}

func randomTokenHex(nBytes int) (string, error) {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func (m *PodMutator) resolveSpec(ctx context.Context, pod *corev1.Pod) fleetv1alpha1.ETraceInstrumentationSpec {
	out := fleetv1alpha1.ETraceInstrumentationSpec{
		SDKImage:           m.DefaultSDKImage,
		DefaultCudaVersion: m.DefaultCudaVer,
		HostSocketBaseDir:  m.DefaultSocketRoot,
		ClockErrorNs:       m.DefaultClockErrNs,
	}
	if out.SDKImage == "" {
		out.SDKImage = "ghcr.io/rainyzhou2/etrace-sdk:0.2.0"
	}
	if out.DefaultCudaVersion == "" {
		out.DefaultCudaVersion = "12.8"
	}
	if out.HostSocketBaseDir == "" {
		out.HostSocketBaseDir = "/var/run/etrace/jobs"
	}
	if out.ClockErrorNs <= 0 {
		out.ClockErrorNs = 1_000_000
	}
	if m.Client == nil || pod.Namespace == "" {
		return out
	}
	crName := pod.Annotations[AnnotationInstrumentation]
	if crName == "" {
		crName = "default"
	}
	var cr fleetv1alpha1.ETraceInstrumentation
	if err := m.Client.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: crName}, &cr); err == nil {
		if cr.Spec.SDKImage != "" {
			out.SDKImage = cr.Spec.SDKImage
		}
		if cr.Spec.DefaultCudaVersion != "" {
			out.DefaultCudaVersion = cr.Spec.DefaultCudaVersion
		}
		if cr.Spec.HostSocketBaseDir != "" {
			out.HostSocketBaseDir = cr.Spec.HostSocketBaseDir
		}
		if cr.Spec.ClockErrorNs > 0 {
			out.ClockErrorNs = cr.Spec.ClockErrorNs
		}
	}
	return out
}

func deriveJobIDAndOwner(pod *corev1.Pod) (string, *metav1.OwnerReference) {
	for i := range pod.OwnerReferences {
		ref := pod.OwnerReferences[i]
		kind := strings.ToLower(ref.Kind)
		switch kind {
		case "pytorchjob", "rayjob", "raycluster", "job", "statefulset", "tfjob", "mpijob":
			prefix := sanitizeIdent(kind+"-"+ref.Name, 96)
			uidPart := shortHash(string(ref.UID) + ":" + ref.Name)
			refCopy := ref
			return fmt.Sprintf("%s-%s", prefix, uidPart), &refCopy
		}
	}
	if len(pod.OwnerReferences) > 0 {
		ref := pod.OwnerReferences[0]
		prefix := sanitizeIdent(strings.ToLower(ref.Kind)+"-"+ref.Name, 96)
		uidPart := shortHash(string(ref.UID) + ":" + ref.Name)
		return fmt.Sprintf("%s-%s", prefix, uidPart), &ref
	}
	baseName := pod.Name
	if baseName == "" {
		baseName = pod.GenerateName
	}
	prefix := sanitizeIdent("pod-"+baseName, 96)
	uidPart := shortHash(string(pod.UID) + ":" + baseName)
	return fmt.Sprintf("%s-%s", prefix, uidPart), nil
}

// allocateMembershipEpoch tracks distributed worker membership in a per-job ConfigMap.
// Initial concurrent workers share epoch 1; whenever an existing worker slot is replaced
// (new Pod UID or re-admission of an already-registered worker name), the epoch increments
// monotonically so NCCL/CUPTI event sequences never collide across elastic restarts.
func (m *PodMutator) allocateMembershipEpoch(ctx context.Context, ns, jobID string, pod *corev1.Pod, owner *metav1.OwnerReference) (uint64, error) {
	if m.Client == nil || ns == "" {
		return 1, nil
	}
	cmName := "etrace-epoch-" + shortHash(jobID)
	memberKey := pod.Name
	if memberKey == "" {
		memberKey = pod.GenerateName + string(pod.UID)
	}
	memberToken := string(pod.UID)
	if memberToken == "" {
		// During live admission before etcd assigns pod.UID, generate a unique incarnation nonce.
		nonce, err := randomTokenHex(8)
		if err != nil {
			return 0, err
		}
		memberToken = "inc-" + nonce
	}

	var allocated uint64 = 1
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var cm corev1.ConfigMap
		err := m.Client.Get(ctx, types.NamespacedName{Namespace: ns, Name: cmName}, &cm)
		if apierrors.IsNotFound(err) {
			members, _ := json.Marshal(map[string]string{memberKey: memberToken})
			createCM := corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      cmName,
					Namespace: ns,
					Labels: map[string]string{
						"app.kubernetes.io/managed-by": "etrace-operator",
						"etrace.io/job-hash":           shortHash(jobID),
					},
				},
				Data: map[string]string{
					"job_id":  jobID,
					"epoch":   "1",
					"members": string(members),
				},
			}
			if owner != nil && owner.UID != "" {
				createCM.OwnerReferences = []metav1.OwnerReference{*owner}
			}
			if createErr := m.Client.Create(ctx, &createCM); createErr != nil {
				if apierrors.IsAlreadyExists(createErr) {
					return apierrors.NewConflict(corev1.Resource("configmaps"), cmName, createErr)
				}
				return createErr
			}
			allocated = 1
			return nil
		}
		if err != nil {
			return err
		}

		curEpoch, _ := strconv.ParseUint(cm.Data["epoch"], 10, 64)
		if curEpoch == 0 {
			curEpoch = 1
		}
		members := map[string]string{}
		if raw := cm.Data["members"]; raw != "" {
			_ = json.Unmarshal([]byte(raw), &members)
		}

		if prevToken, exists := members[memberKey]; exists && prevToken != memberToken {
			curEpoch++
			members = map[string]string{memberKey: memberToken}
		} else {
			members[memberKey] = memberToken
		}
		encoded, _ := json.Marshal(members)
		if cm.Data == nil {
			cm.Data = map[string]string{}
		}
		cm.Data["job_id"] = jobID
		cm.Data["epoch"] = strconv.FormatUint(curEpoch, 10)
		cm.Data["members"] = string(encoded)
		if err := m.Client.Update(ctx, &cm); err != nil {
			return err
		}
		allocated = curEpoch
		return nil
	})
	return allocated, err
}

func (m *PodMutator) ensureScopedTokenSecret(ctx context.Context, ns, jobID string, owner *metav1.OwnerReference) (string, error) {
	secName := "etrace-token-" + shortHash(jobID)
	if m.Client == nil || ns == "" {
		return secName, nil
	}
	var existing corev1.Secret
	if err := m.Client.Get(ctx, types.NamespacedName{Namespace: ns, Name: secName}, &existing); err == nil {
		return secName, nil
	}
	roTok, err := randomTokenHex(24)
	if err != nil {
		return "", err
	}
	rwTok, err := randomTokenHex(24)
	if err != nil {
		return "", err
	}
	scopedYAML := fmt.Sprintf(
		"scoped_tokens:\n  - token: %q\n    read_only: true\n    authorized_jobs: [%q]\n  - token: %q\n    read_only: false\n    authorized_jobs: [%q]\n",
		roTok, jobID, rwTok, jobID,
	)
	sec := corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secName,
			Namespace: ns,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "etrace-operator",
				"etrace.io/job-hash":           shortHash(jobID),
			},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"job-id":             []byte(jobID),
			"read-only-token":    []byte(roTok),
			"read-write-token":   []byte(rwTok),
			"scoped-tokens.yaml": []byte(scopedYAML),
		},
	}
	if owner != nil && owner.UID != "" {
		sec.OwnerReferences = []metav1.OwnerReference{*owner}
	}
	if err := m.Client.Create(ctx, &sec); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", err
	}
	return secName, nil
}

func effectiveRunAsUser(pod *corev1.Pod) int64 {
	for _, c := range pod.Spec.Containers {
		if c.SecurityContext != nil && c.SecurityContext.RunAsUser != nil {
			return *c.SecurityContext.RunAsUser
		}
	}
	if pod.Spec.SecurityContext != nil && pod.Spec.SecurityContext.RunAsUser != nil {
		return *pod.Spec.SecurityContext.RunAsUser
	}
	return 0
}

func upsertEnv(envs []corev1.EnvVar, name, val string) []corev1.EnvVar {
	for i := range envs {
		if envs[i].Name == name {
			envs[i].Value = val
			envs[i].ValueFrom = nil
			return envs
		}
	}
	return append(envs, corev1.EnvVar{Name: name, Value: val})
}

func prependPathEnv(envs []corev1.EnvVar, name, prefix string) []corev1.EnvVar {
	for i := range envs {
		if envs[i].Name == name && envs[i].ValueFrom == nil {
			if envs[i].Value == "" {
				envs[i].Value = prefix
			} else if !strings.Contains(envs[i].Value, prefix) {
				envs[i].Value = prefix + ":" + envs[i].Value
			}
			return envs
		}
	}
	return append(envs, corev1.EnvVar{Name: name, Value: prefix})
}

func (m *PodMutator) MutatePod(ctx context.Context, pod *corev1.Pod) error {
	if pod == nil || len(pod.Annotations) == 0 {
		return nil
	}
	if pod.Annotations[AnnotationInjected] == "true" {
		return nil
	}
	caps, ok := parseCapabilities(pod.Annotations[AnnotationInstrument])
	if !ok {
		return nil
	}

	spec := m.resolveSpec(ctx, pod)
	cudaVer := strings.TrimSpace(pod.Annotations[AnnotationCudaVersion])
	if cudaVer == "" {
		cudaVer = spec.DefaultCudaVersion
	}
	cudaVer = sanitizeIdent(cudaVer, 16)

	jobID, owner := deriveJobIDAndOwner(pod)
	epoch, err := m.allocateMembershipEpoch(ctx, pod.Namespace, jobID, pod, owner)
	if err != nil {
		return fmt.Errorf("allocate membership epoch: %w", err)
	}
	secName, err := m.ensureScopedTokenSecret(ctx, pod.Namespace, jobID, owner)
	if err != nil {
		return fmt.Errorf("ensure scoped token secret: %w", err)
	}

	jobSocketDir := path.Join(spec.HostSocketBaseDir, jobID)
	factSocket := path.Join(jobSocketDir, "events.sock")
	uid := effectiveRunAsUser(pod)

	hostDirOrCreate := corev1.HostPathDirectoryOrCreate
	pod.Spec.Volumes = append(pod.Spec.Volumes,
		corev1.Volume{
			Name:         "etrace-sdk",
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		},
		corev1.Volume{
			Name: "etrace-job-socket",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: jobSocketDir,
					Type: &hostDirOrCreate,
				},
			},
		},
	)

	initScript := fmt.Sprintf(
		"mkdir -p %[1]s/lib %[1]s/python && "+
			"if [ -d /opt/etrace-sdk/cuda-%[2]s ]; then cp -a /opt/etrace-sdk/cuda-%[2]s/. %[1]s/lib/; "+
			"elif [ -d /opt/etrace-sdk/lib ]; then cp -a /opt/etrace-sdk/lib/. %[1]s/lib/; fi && "+
			"if [ -d /opt/etrace-sdk/python ]; then cp -a /opt/etrace-sdk/python/. %[1]s/python/; fi && "+
			"chmod 0700 %[3]s && if [ \"$(id -u)\" = \"0\" ] && [ %[4]d -gt 0 ]; then chown %[4]d %[3]s; fi",
		sdkMountPath, cudaVer, jobSocketDir, uid,
	)

	allowPrivEsc := false
	initRunAsUser := uid
	var initSecCtx *corev1.SecurityContext
	if uid > 0 {
		// Run initContainer as root if permitted only when chown is needed, or as workload UID directly
		// when HostPath DirectoryOrCreate allows owner write. Running as workload UID avoids root requirement!
		initSecCtx = &corev1.SecurityContext{
			RunAsUser:                &initRunAsUser,
			AllowPrivilegeEscalation: &allowPrivEsc,
		}
	}

	pod.Spec.InitContainers = append(pod.Spec.InitContainers, corev1.Container{
		Name:            "etrace-sdk-init",
		Image:           spec.SDKImage,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Command:         []string{"/bin/sh", "-ec", initScript},
		SecurityContext: initSecCtx,
		VolumeMounts: []corev1.VolumeMount{
			{Name: "etrace-sdk", MountPath: sdkMountPath},
			{Name: "etrace-job-socket", MountPath: jobSocketDir},
		},
	})

	epochStr := strconv.FormatUint(epoch, 10)
	clockErrStr := strconv.FormatInt(spec.ClockErrorNs, 10)
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		c.VolumeMounts = append(c.VolumeMounts,
			corev1.VolumeMount{Name: "etrace-sdk", MountPath: sdkMountPath, ReadOnly: true},
			corev1.VolumeMount{Name: "etrace-job-socket", MountPath: jobSocketDir},
		)
		c.Env = upsertEnv(c.Env, "ETRACE_JOB_ID", jobID)
		c.Env = upsertEnv(c.Env, "ETRACE_MEMBERSHIP_EPOCH", epochStr)
		c.Env = upsertEnv(c.Env, "ETRACE_FACT_SOCKET", factSocket)
		c.Env = upsertEnv(c.Env, "ETRACE_CLOCK_ERROR_NS", clockErrStr)
		if caps.nccl {
			c.Env = upsertEnv(c.Env, "NCCL_PROFILER_PLUGIN", sdkMountPath+"/lib/libnccl-profiler-etrace.so")
		}
		if caps.cupti {
			c.Env = upsertEnv(c.Env, "CUDA_INJECTION64_PATH", sdkMountPath+"/lib/libetrace-cupti.so")
		}
		if caps.otel {
			c.Env = upsertEnv(c.Env, "OTEL_PYTHON_CONTEXT", "etrace_contextvars_context")
			c.Env = prependPathEnv(c.Env, "PYTHONPATH", sdkMountPath+"/python")
			c.Env = prependPathEnv(c.Env, "LD_LIBRARY_PATH", sdkMountPath+"/lib")
		}
	}

	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[AnnotationInjected] = "true"
	pod.Annotations[AnnotationJobID] = jobID
	pod.Annotations[AnnotationMembershipEpoch] = epochStr
	pod.Annotations[AnnotationScopedSecretName] = secName
	return nil
}
