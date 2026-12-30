package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	fleet "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	maxPolicyTargets = 2048
	maxPolicyNodes   = 256
	maxPolicyPages   = 512
	maxBindingErrors = 16
)

type bindingLease struct {
	ID          string `json:"binding_id"`
	Generation  int64  `json:"generation"`
	NodeName    string `json:"node_name"`
	NodeUID     string `json:"node_uid"`
	BootID      string `json:"boot_id"`
	PodName     string `json:"pod_name"`
	PodUID      string `json:"pod_uid"`
	ContainerID string `json:"container_id"`
	JobID       string `json:"job_id"`
	PID         int32  `json:"target_pid"`
	Config      string `json:"config_digest"`
	Rollback    bool   `json:"rollback,omitempty"`
}

type bindingJournal map[string]bindingLease

func digestBytes(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func validDigest(value string) bool {
	if len(value) != 64 {
		return false
	}
	raw, err := hex.DecodeString(value)
	return err == nil && hex.EncodeToString(raw) == value
}

func (j bindingJournal) ordered() []bindingLease {
	rows := slices.Collect(maps.Values(j))
	slices.SortFunc(rows, func(a, b bindingLease) int {
		if a.NodeUID != b.NodeUID {
			return strings.Compare(a.NodeUID, b.NodeUID)
		}
		return strings.Compare(a.ID, b.ID)
	})
	return rows
}

func pageName(p *fleet.CausalityPolicy, index, slot int) string {
	return fmt.Sprintf("etrace-bind-%s-%d-%d", digestBytes([]byte(p.UID))[:32], index, slot)
}

func (r *CausalityPolicyReconciler) journalReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *CausalityPolicyReconciler) verifyPolicy(ctx context.Context, p *fleet.CausalityPolicy) error {
	var live fleet.CausalityPolicy
	if err := r.journalReader().Get(ctx, client.ObjectKeyFromObject(p), &live); err != nil {
		return err
	}
	if live.UID != p.UID || live.ResourceVersion != p.ResourceVersion {
		return errors.New("binding policy superseded")
	}
	return nil
}

func (r *CausalityPolicyReconciler) page(ctx context.Context, p *fleet.CausalityPolicy, ref fleet.BindingPage) ([]bindingLease, error) {
	invalid := errors.New("invalid binding journal page")
	if !validDigest(ref.Digest) || ref.Count < 1 || ref.Count > maxSetEntries {
		return nil, invalid
	}
	var page core.ConfigMap
	key := client.ObjectKey{Namespace: p.Namespace, Name: ref.ConfigMap}
	err := r.Client.Get(ctx, key, &page)
	if r.APIReader != nil && (apierrors.IsNotFound(err) || (err == nil && digestBytes([]byte(page.Data["bindings.json"])) != ref.Digest)) {
		err = r.APIReader.Get(ctx, key, &page)
	}
	if err != nil {
		return nil, err
	}
	raw := []byte(page.Data["bindings.json"])
	if !metav1.IsControlledBy(&page, p) || len(raw) > maxSetBytes || digestBytes(raw) != ref.Digest {
		return nil, invalid
	}
	var rows []bindingLease
	if json.Unmarshal(raw, &rows) != nil || int(ref.Count) != len(rows) {
		return nil, invalid
	}
	for _, row := range rows {
		if !validDigest(row.ID) || !validDigest(row.Config) || row.Generation <= 0 || row.NodeUID != ref.NodeUID || row.NodeName != ref.NodeName {
			return nil, invalid
		}
	}
	return rows, nil
}

func (r *CausalityPolicyReconciler) readJournal(ctx context.Context, p *fleet.CausalityPolicy) (bindingJournal, error) {
	result := bindingJournal{}
	if len(p.Status.BindingPages) > maxPolicyPages {
		return nil, errors.New("too many binding journal pages")
	}
	for index, ref := range p.Status.BindingPages {
		if ref.ConfigMap != pageName(p, index, 0) && ref.ConfigMap != pageName(p, index, 1) {
			return nil, errors.New("invalid binding page slot")
		}
		rows, err := r.page(ctx, p, ref)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if _, exists := result[row.ID]; exists || len(result) >= maxPolicyTargets || row.Generation > p.Status.Generation {
				return nil, errors.New("invalid binding generation or duplicate lease")
			}
			result[row.ID] = row
		}
	}
	return result, nil
}

// Alternate two slots so a failed status write leaves the previous digest readable.
// Authorization always comes from the policy. A page can only identify an old generation.
func (r *CausalityPolicyReconciler) stagePage(ctx context.Context, p *fleet.CausalityPolicy, ref fleet.BindingPage, raw []byte) error {
	var page core.ConfigMap
	key := client.ObjectKey{Namespace: p.Namespace, Name: ref.ConfigMap}
	err := r.journalReader().Get(ctx, key, &page)
	create := apierrors.IsNotFound(err)
	if !create && err != nil {
		return err
	}
	if create {
		page.ObjectMeta = metav1.ObjectMeta{Name: ref.ConfigMap, Namespace: p.Namespace,
			Labels:          map[string]string{"app.kubernetes.io/managed-by": "etrace-operator", "etrace.io/binding-page": "true"},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(p, fleet.GroupVersion.WithKind("CausalityPolicy"))}}
	} else {
		if !metav1.IsControlledBy(&page, p) || page.Labels["etrace.io/binding-page"] != "true" || !page.DeletionTimestamp.IsZero() {
			return errors.New("binding page ownership conflict")
		}
		if digestBytes([]byte(page.Data["bindings.json"])) == ref.Digest {
			return nil
		}
	}
	if err := r.verifyPolicy(ctx, p); err != nil {
		return err
	}
	page.Data = map[string]string{"bindings.json": string(raw)}
	if create {
		return r.Client.Create(ctx, &page)
	}
	return r.Client.Update(ctx, &page)
}

func (r *CausalityPolicyReconciler) writeJournal(ctx context.Context, p *fleet.CausalityPolicy, journal bindingJournal) ([]fleet.BindingPage, error) {
	var refs []fleet.BindingPage
	for rows := journal.ordered(); len(rows) > 0; {
		n := 1
		for n < min(len(rows), maxSetEntries) && rows[n].NodeUID == rows[0].NodeUID {
			n++
		}
		raw, err := json.Marshal(rows[:n])
		if err != nil || len(raw) > maxSetBytes || len(refs) >= maxPolicyPages {
			return nil, errors.New("binding journal exceeds limits")
		}
		digest := digestBytes(raw)
		index := len(refs)
		slot := 0
		var previous fleet.BindingPage
		if index < len(p.Status.BindingPages) {
			previous = p.Status.BindingPages[index]
			if previous.ConfigMap == pageName(p, index, slot) {
				slot = 1
			}
		}
		ref := fleet.BindingPage{NodeName: rows[0].NodeName, NodeUID: rows[0].NodeUID, ConfigMap: pageName(p, index, slot), Digest: digest, Count: int32(n)}
		if previous.Digest == digest {
			ref = previous
		} else if err := r.stagePage(ctx, p, ref, raw); err != nil {
			return nil, err
		}
		refs = append(refs, ref)
		rows = rows[n:]
	}
	return refs, nil
}
