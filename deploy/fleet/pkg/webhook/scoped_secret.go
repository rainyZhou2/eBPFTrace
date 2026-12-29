package webhook

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func scopedPolicy(tenant, job, reader, writer string) string {
	var out strings.Builder
	out.WriteString("scoped_tokens:\n")
	for i, token := range []string{reader, writer} {
		fmt.Fprintf(&out, "  - token: %q\n    tenant: %q\n    read_only: %t\n    jobs: [%q]\n", token, tenant, i == 0, job)
	}
	return out.String()
}

func (m *PodMutator) ensureScopedTokenSecret(ctx context.Context, ns, jobID string, owner *metav1.OwnerReference) (string, error) {
	tenant := m.Tenant
	if tenant == "" {
		tenant = "default"
	}
	if len(tenant) > 128 || nonJobIDChars.MatchString(tenant) {
		return "", fmt.Errorf("invalid configured tenant")
	}
	key := types.NamespacedName{Namespace: ns, Name: "etrace-token-" + shortHash(jobID)}
	if m.Client == nil || ns == "" {
		return key.Name, nil
	}
	existing := func() error {
		_, err := JobWriter(ctx, m.Client, ns, tenant, jobID)
		return err
	}
	if err := existing(); !apierrors.IsNotFound(err) {
		return key.Name, err
	}
	reader, err := randomTokenHex(24)
	if err != nil {
		return "", err
	}
	writer, err := randomTokenHex(24)
	if err != nil {
		return "", err
	}
	secret := corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: ns, Labels: map[string]string{
			"app.kubernetes.io/managed-by": "etrace-operator", "etrace.io/job-hash": shortHash(jobID),
		}},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"job-id": []byte(jobID), "tenant": []byte(tenant),
			"read-only-token": []byte(reader), "read-write-token": []byte(writer),
			"scoped-tokens.yaml": []byte(scopedPolicy(tenant, jobID, reader, writer)),
		},
	}
	if owner != nil && owner.UID != "" {
		secret.OwnerReferences = []metav1.OwnerReference{*owner}
	}
	err = m.Client.Create(ctx, &secret)
	if apierrors.IsAlreadyExists(err) {
		err = existing()
	}
	return key.Name, err
}

func JobWriter(ctx context.Context, readerClient client.Reader, namespace, tenant, jobID string) (string, error) {
	if tenant == "" {
		tenant = "default"
	}
	key := types.NamespacedName{Namespace: namespace, Name: "etrace-token-" + shortHash(jobID)}
	var secret corev1.Secret
	if err := readerClient.Get(ctx, key, &secret); err != nil {
		return "", err
	}
	data := secret.Data
	reader, writer := string(data["read-only-token"]), string(data["read-write-token"])
	_, roErr := hex.DecodeString(reader)
	_, rwErr := hex.DecodeString(writer)
	if secret.Type != corev1.SecretTypeOpaque || secret.Labels["app.kubernetes.io/managed-by"] != "etrace-operator" ||
		string(data["job-id"]) != jobID || string(data["tenant"]) != tenant ||
		len(reader) != 48 || len(writer) != 48 || reader == writer || roErr != nil || rwErr != nil ||
		string(data["scoped-tokens.yaml"]) != scopedPolicy(tenant, jobID, reader, writer) {
		return "", fmt.Errorf("existing scoped Secret has incompatible identity or policy")
	}
	return writer, nil
}
