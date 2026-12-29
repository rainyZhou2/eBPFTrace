package fleet_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/webhook"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func dockerOutput(cmd *exec.Cmd) (string, error) {
	out, err := cmd.Output()
	if exit, ok := err.(*exec.ExitError); ok && len(exit.Stderr) > 0 {
		return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(string(exit.Stderr)))
	}
	return strings.TrimSpace(string(out)), err
}

func TestFleetQueryHTTPSDockerOutput(t *testing.T) {
	id := strings.Repeat("a1", 32)
	cmd := exec.CommandContext(t.Context(), "sh", "-c", `echo "Pulling image" >&2; echo "$1"; echo "Image ready" >&2`, "sh", id)
	got, err := dockerOutput(cmd)
	if err != nil || got != id {
		t.Fatalf("detached container ID = %q, error = %v", got, err)
	}

	cmd = exec.CommandContext(t.Context(), "sh", "-c", `echo "container unavailable" >&2; exit 1`)
	if _, err := dockerOutput(cmd); err == nil || !strings.Contains(err.Error(), "container unavailable") {
		t.Fatalf("missing Docker failure diagnostics: %v", err)
	}
}

func TestFleetQueryHTTPS(t *testing.T) {
	if os.Getenv("ETRACE_FLEET_E2E") != "1" {
		t.Skip("requires the Linux builder and ClickHouse")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cli := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
	mutator := webhook.PodMutator{Client: cli}
	dir := t.TempDir()
	write := func(name string, content []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), content, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"one", "two"} {
		pod := core.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "etrace", UID: types.UID(name), Annotations: map[string]string{webhook.AnnotationInstrument: "otel"}}, Spec: core.PodSpec{Containers: []core.Container{{Name: "app"}}}}
		if err := mutator.MutatePod(ctx, &pod); err != nil {
			t.Fatal(err)
		}
		var secret core.Secret
		if err := cli.Get(ctx, types.NamespacedName{Namespace: "etrace", Name: pod.Annotations[webhook.AnnotationScopedSecretName]}, &secret); err != nil {
			t.Fatal(err)
		}
		write(name+".yaml", secret.Data["scoped-tokens.yaml"])
		data, err := json.Marshal(secret.Data)
		if err != nil {
			t.Fatal(err)
		}
		write(name+".json", data)
	}
	script, err := os.ReadFile("query_e2e.py")
	if err != nil {
		t.Fatal(err)
	}
	write("query.py", script)
	migration, query := mountedConfigs(t)
	write("migrate.yaml", []byte(migration))
	write("query.yaml", []byte(query))
	password := rand.Text()
	docker := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "docker", args...)
		cmd.Env = append(os.Environ(), "CLICKHOUSE_USER=etrace", "CLICKHOUSE_PASSWORD="+password)
		out, err := dockerOutput(cmd)
		if err != nil {
			t.Fatalf("docker %s: %v", args[0], err)
		}
		return out
	}
	image := os.Getenv("CLICKHOUSE_IMAGE")
	if image == "" {
		image = "clickhouse/clickhouse-server:24.8"
	}
	volume := os.Getenv("BUILD_VOLUME")
	if volume == "" {
		volume = "etrace-build"
	}
	const serve = `set -eu
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost -addext subjectAltName=DNS:localhost -keyout /tmp/db.key -out /tmp/db.crt
chown clickhouse /tmp/db.key
echo '<clickhouse><tcp_port_secure>9440</tcp_port_secure><openSSL><server><certificateFile>/tmp/db.crt</certificateFile><privateKeyFile>/tmp/db.key</privateKeyFile></server></openSSL></clickhouse>' > /etc/clickhouse-server/config.d/tls.xml
exec /entrypoint.sh`
	id := docker("run", "--rm", "-d", "--network", "none", "-e", "CLICKHOUSE_USER", "-e", "CLICKHOUSE_PASSWORD", "--entrypoint", "sh", image, "-c", serve)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := exec.CommandContext(cleanup, "docker", "rm", "-f", id).Run(); err != nil {
			t.Errorf("ClickHouse cleanup: %v", err)
		}
	}()
	publicCert := docker("exec", id, "sh", "-ec", `for n in $(seq 1 15); do if openssl x509 -in /tmp/db.crt 2>/dev/null; then exit 0; fi; sleep 1; done; exit 1`)
	write("db.crt", []byte(publicCert+"\n"))
	mount := volume + ":/build:ro"
	if binary := os.Getenv("ETRACE_E2E_BINARY"); binary != "" {
		mount = binary + ":/build/etrace:ro"
	}
	builder := os.Getenv("BUILDER")
	if builder == "" {
		builder = "etrace-cpp-builder"
	}
	t.Log(docker("run", "--rm", "--network", "container:"+id, "-v", mount, "-v", dir+":/keys:ro", "-e", "CLICKHOUSE_USER", "-e", "CLICKHOUSE_PASSWORD", builder, "python3", "/keys/query.py"))
}
