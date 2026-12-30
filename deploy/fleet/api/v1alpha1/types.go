package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ETraceInstrumentationSpec defines cluster/namespace SDK injection defaults for
// workloads annotated with `etrace.io/instrument: "nccl,cupti,otel"`.
type ETraceInstrumentationSpec struct {
	// SDKImage provides version-matched libnccl-profiler-etrace.so, libetrace-cupti.so,
	// libetrace_ctx.so, and Python etrace_otel packages copied via InitContainer.
	SDKImage string `json:"sdkImage"`
	// DefaultCudaVersion selects the toolkit ABI directory (e.g. "12.8" or "13.0")
	// when a Pod does not set `etrace.io/cuda-version`.
	DefaultCudaVersion string `json:"defaultCudaVersion,omitempty"`
	// HostSocketBaseDir is the host root under which UID-isolated per-job UNIX
	// datagram socket directories are allocated.
	HostSocketBaseDir string `json:"hostSocketBaseDir,omitempty"`
	// ClockErrorNs configures ETRACE_CLOCK_ERROR_NS injected into target containers.
	ClockErrorNs int64 `json:"clockErrorNs,omitempty"`
}

type ETraceInstrumentationStatus struct {
	InjectedPods int64 `json:"injectedPods,omitempty"`
}

type ETraceInstrumentation struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ETraceInstrumentationSpec   `json:"spec,omitempty"`
	Status ETraceInstrumentationStatus `json:"status,omitempty"`
}

type ETraceInstrumentationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ETraceInstrumentation `json:"items"`
}

// CausalityPolicySpec binds node-local Linux/GPU causality probes to scheduled Pods
// matching PodSelector and automatically archives a terminal diagnosis on completion.
type CausalityPolicySpec struct {
	BindingMode     string               `json:"bindingMode,omitempty"`
	ClusterUID      string               `json:"clusterUid,omitempty"`
	AttemptID       string               `json:"attemptId,omitempty"`
	Generation      int64                `json:"generation,omitempty"`
	Targets         []ProbeTarget        `json:"targets,omitempty"`
	PodSelector     metav1.LabelSelector `json:"podSelector"`
	ClusterTier     string               `json:"clusterTier,omitempty"`
	AllowedProbes   []string             `json:"allowedProbes"`
	AutoFollowups   bool                 `json:"autoFollowups,omitempty"`
	EventsPerSecond int32                `json:"eventsPerSecond,omitempty"`
	TriggerWaitNs   int64                `json:"triggerWaitNs,omitempty"`
	TriggerP99Ns    int64                `json:"triggerP99Ns,omitempty"`
	TriggerStepNs   int64                `json:"triggerStepNs,omitempty"`
	TriggerTtftNs   int64                `json:"triggerTtftNs,omitempty"`
	TriggerTpotNs   int64                `json:"triggerTpotNs,omitempty"`
	// ArchiveOnTerminal triggers and stores a terminal diagnosis snapshot via etrace-query
	// when a tracked Pod transitions to Succeeded or Failed.
	ArchiveOnTerminal bool `json:"archiveOnTerminal,omitempty"`
}

type ProbeTarget struct {
	JobID            string          `json:"jobId"`
	NodeName         string          `json:"nodeName"`
	NodeUID          string          `json:"nodeUid"`
	BootID           string          `json:"bootId"`
	PodName          string          `json:"podName"`
	PodUID           string          `json:"podUid"`
	ContainerID      string          `json:"containerId"`
	TargetPID        int32           `json:"targetPid"`
	ProcessBirth     int64           `json:"processBirth"`
	PIDNamespace     int64           `json:"pidNamespace"`
	SDKSocket        bool            `json:"sdkSocket,omitempty"`
	Members          []ProcessMember `json:"members,omitempty"`
	RevokeGeneration int64           `json:"revokeGeneration,omitempty"`
}

type ProcessMember struct {
	GroupUID          string `json:"groupUuid"`
	MembershipEpoch   int64  `json:"membershipEpoch"`
	Rank              int32  `json:"rank"`
	LocalRank         int32  `json:"localRank"`
	DeviceUUID        string `json:"deviceUuid,omitempty"`
	Partition         string `json:"partition,omitempty"`
	ContextGeneration int64  `json:"contextGeneration,omitempty"`
}

type BindingPage struct {
	NodeName  string `json:"nodeName"`
	NodeUID   string `json:"nodeUid"`
	ConfigMap string `json:"configMap"`
	Digest    string `json:"digest"`
	Count     int32  `json:"count"`
}

type ActiveProbeBinding struct {
	BindingID   string      `json:"bindingId,omitempty"`
	PodUID      string      `json:"podUid,omitempty"`
	ContainerID string      `json:"containerId,omitempty"`
	PodName     string      `json:"podName"`
	NodeName    string      `json:"nodeName"`
	JobID       string      `json:"jobId"`
	TargetPID   int32       `json:"targetPid"`
	BoundAt     metav1.Time `json:"boundAt"`
}

type ArchivedDiagnosis struct {
	PodUID            string      `json:"podUid,omitempty"`
	PodName           string      `json:"podName"`
	JobID             string      `json:"jobId"`
	PodPhase          string      `json:"podPhase"`
	DiagnosisID       string      `json:"diagnosisId"`
	SnapshotConfigMap string      `json:"snapshotConfigMap"`
	ArchivedAt        metav1.Time `json:"archivedAt"`
}

type CausalityPolicyStatus struct {
	BindingPhase       string               `json:"bindingPhase,omitempty"`
	Generation         int64                `json:"generation,omitempty"`
	ObservedGeneration int64                `json:"observedGeneration,omitempty"`
	TargetCount        int32                `json:"targetCount,omitempty"`
	ActiveCount        int32                `json:"activeCount,omitempty"`
	BindingPages       []BindingPage        `json:"bindingPages,omitempty"`
	BindingErrors      map[string]string    `json:"bindingErrors,omitempty"`
	ActiveBindings     []ActiveProbeBinding `json:"activeBindings,omitempty"`
	ArchivedDiagnoses  []ArchivedDiagnosis  `json:"archivedDiagnoses,omitempty"`
}

type CausalityPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   CausalityPolicySpec   `json:"spec,omitempty"`
	Status CausalityPolicyStatus `json:"status,omitempty"`
}

type CausalityPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CausalityPolicy `json:"items"`
}

type ClusterPhase string

const (
	ClusterPhaseIdle                     ClusterPhase = "Idle"
	ClusterPhaseMigratingSchema          ClusterPhase = "MigratingSchema"
	ClusterPhaseRollingGraphWorker       ClusterPhase = "RollingGraphWorker"
	ClusterPhaseRollingControlPlane      ClusterPhase = "RollingControlPlane"
	ClusterPhaseCanaryAgent              ClusterPhase = "CanaryAgent"
	ClusterPhaseDisablingAdaptiveCapture ClusterPhase = "DisablingAdaptiveCapture"
	ClusterPhaseDrainingQueues           ClusterPhase = "DrainingQueues"
	ClusterPhaseScalingDownWorker        ClusterPhase = "ScalingDownWorker"
	ClusterPhaseRollingBackWorkloads     ClusterPhase = "RollingBackWorkloads"
	ClusterPhaseReady                    ClusterPhase = "Ready"
	ClusterPhaseFailed                   ClusterPhase = "Failed"
)

type RollbackSpec struct {
	TargetVersion       string `json:"targetVersion,omitempty"`
	DrainTimeoutSeconds int64  `json:"drainTimeoutSeconds,omitempty"`
}

type MigrationSpec struct {
	ConfigMap         string `json:"configMap,omitempty"`
	CredentialsSecret string `json:"credentialsSecret,omitempty"`
	CASecret          string `json:"caSecret,omitempty"`
	TimeoutSeconds    int64  `json:"timeoutSeconds,omitempty"`
	Attempt           int32  `json:"attempt,omitempty"`
}

// ETraceClusterSpec codifies the production rollout & rollback state machine
// from docs/reliability.md.
type ETraceClusterSpec struct {
	Migration           MigrationSpec `json:"migration,omitempty"`
	ImageRepository     string        `json:"imageRepository"`
	Version             string        `json:"version"`
	GraphWorkerReplicas int32         `json:"graphWorkerReplicas,omitempty"`
	AgentCanarySteps    []string      `json:"agentCanarySteps,omitempty"`
	MigrationCommand    []string      `json:"migrationCommand,omitempty"`
	Rollback            RollbackSpec  `json:"rollback,omitempty"`
}

type ETraceClusterStatus struct {
	Phase            ClusterPhase       `json:"phase,omitempty"`
	CurrentVersion   string             `json:"currentVersion,omitempty"`
	TargetVersion    string             `json:"targetVersion,omitempty"`
	CanaryStepIndex  int                `json:"canaryStepIndex,omitempty"`
	DrainStartedAt   *metav1.Time       `json:"drainStartedAt,omitempty"`
	MigrationJobName string             `json:"migrationJobName,omitempty"`
	Message          string             `json:"message,omitempty"`
	Conditions       []metav1.Condition `json:"conditions,omitempty"`
}

type ETraceCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ETraceClusterSpec   `json:"spec,omitempty"`
	Status ETraceClusterStatus `json:"status,omitempty"`
}

type ETraceClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ETraceCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(
		&ETraceInstrumentation{},
		&ETraceInstrumentationList{},
		&CausalityPolicy{},
		&CausalityPolicyList{},
		&ETraceCluster{},
		&ETraceClusterList{},
	)
}
