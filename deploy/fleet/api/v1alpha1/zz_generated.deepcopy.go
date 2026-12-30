package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func (in *ETraceInstrumentation) DeepCopyInto(out *ETraceInstrumentation) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Spec = in.Spec
	out.Status = in.Status
}

func (in *ETraceInstrumentation) DeepCopy() *ETraceInstrumentation {
	if in == nil {
		return nil
	}
	out := new(ETraceInstrumentation)
	in.DeepCopyInto(out)
	return out
}

func (in *ETraceInstrumentation) DeepCopyObject() runtime.Object {
	return in.DeepCopy()
}

func (in *ETraceInstrumentationList) DeepCopyInto(out *ETraceInstrumentationList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ETraceInstrumentation, len(in.Items))
		for i := range in.Items {
			in.Items[i].DeepCopyInto(&out.Items[i])
		}
	}
}

func (in *ETraceInstrumentationList) DeepCopy() *ETraceInstrumentationList {
	if in == nil {
		return nil
	}
	out := new(ETraceInstrumentationList)
	in.DeepCopyInto(out)
	return out
}

func (in *ETraceInstrumentationList) DeepCopyObject() runtime.Object {
	return in.DeepCopy()
}

func (in *CausalityPolicy) DeepCopyInto(out *CausalityPolicy) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.PodSelector.DeepCopyInto(&out.Spec.PodSelector)
	if in.Spec.Targets != nil {
		out.Spec.Targets = append([]ProbeTarget(nil), in.Spec.Targets...)
		for i := range out.Spec.Targets {
			out.Spec.Targets[i].Members = append([]ProcessMember(nil), in.Spec.Targets[i].Members...)
		}
	}
	if in.Status.BindingPages != nil {
		out.Status.BindingPages = append([]BindingPage(nil), in.Status.BindingPages...)
	}
	if in.Spec.AllowedProbes != nil {
		out.Spec.AllowedProbes = append([]string(nil), in.Spec.AllowedProbes...)
	}
	if in.Status.BindingErrors != nil {
		out.Status.BindingErrors = make(map[string]string, len(in.Status.BindingErrors))
		for k, v := range in.Status.BindingErrors {
			out.Status.BindingErrors[k] = v
		}
	}
	if in.Status.ActiveBindings != nil {
		out.Status.ActiveBindings = make([]ActiveProbeBinding, len(in.Status.ActiveBindings))
		copy(out.Status.ActiveBindings, in.Status.ActiveBindings)
	}
	if in.Status.ArchivedDiagnoses != nil {
		out.Status.ArchivedDiagnoses = make([]ArchivedDiagnosis, len(in.Status.ArchivedDiagnoses))
		copy(out.Status.ArchivedDiagnoses, in.Status.ArchivedDiagnoses)
	}
}

func (in *CausalityPolicy) DeepCopy() *CausalityPolicy {
	if in == nil {
		return nil
	}
	out := new(CausalityPolicy)
	in.DeepCopyInto(out)
	return out
}

func (in *CausalityPolicy) DeepCopyObject() runtime.Object {
	return in.DeepCopy()
}

func (in *CausalityPolicyList) DeepCopyInto(out *CausalityPolicyList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]CausalityPolicy, len(in.Items))
		for i := range in.Items {
			in.Items[i].DeepCopyInto(&out.Items[i])
		}
	}
}

func (in *CausalityPolicyList) DeepCopy() *CausalityPolicyList {
	if in == nil {
		return nil
	}
	out := new(CausalityPolicyList)
	in.DeepCopyInto(out)
	return out
}

func (in *CausalityPolicyList) DeepCopyObject() runtime.Object {
	return in.DeepCopy()
}

func (in *ETraceCluster) DeepCopyInto(out *ETraceCluster) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Spec = in.Spec
	if in.Spec.AgentCanarySteps != nil {
		out.Spec.AgentCanarySteps = append([]string(nil), in.Spec.AgentCanarySteps...)
	}
	if in.Spec.MigrationCommand != nil {
		out.Spec.MigrationCommand = append([]string(nil), in.Spec.MigrationCommand...)
	}
	out.Status = in.Status
	if in.Status.DrainStartedAt != nil {
		t := *in.Status.DrainStartedAt
		out.Status.DrainStartedAt = &t
	}
	if in.Status.Conditions != nil {
		out.Status.Conditions = make([]metav1.Condition, len(in.Status.Conditions))
		for i := range in.Status.Conditions {
			in.Status.Conditions[i].DeepCopyInto(&out.Status.Conditions[i])
		}
	}
}

func (in *ETraceCluster) DeepCopy() *ETraceCluster {
	if in == nil {
		return nil
	}
	out := new(ETraceCluster)
	in.DeepCopyInto(out)
	return out
}

func (in *ETraceCluster) DeepCopyObject() runtime.Object {
	return in.DeepCopy()
}

func (in *ETraceClusterList) DeepCopyInto(out *ETraceClusterList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ETraceCluster, len(in.Items))
		for i := range in.Items {
			in.Items[i].DeepCopyInto(&out.Items[i])
		}
	}
}

func (in *ETraceClusterList) DeepCopy() *ETraceClusterList {
	if in == nil {
		return nil
	}
	out := new(ETraceClusterList)
	in.DeepCopyInto(out)
	return out
}

func (in *ETraceClusterList) DeepCopyObject() runtime.Object {
	return in.DeepCopy()
}
