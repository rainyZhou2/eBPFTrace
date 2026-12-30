// SPDX-License-Identifier: Apache-2.0
package etrace

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const sample = `{"schema":"etrace.result/v1","status":"PARTIAL","claims":[],"metrics":{"absent_ns":null,"zero_ns":"0","wait_ns":"18446744073709551615"},"missing_evidence":["owner"]}`

func TestMetricPresence(t *testing.T) {
	result, err := parse([]byte(sample))
	if err != nil || result.Status != Partial || result.ProvenanceVerified || result.Metrics["absent_ns"] != nil ||
		*result.Metrics["zero_ns"] != 0 || *result.Metrics["wait_ns"] != math.MaxUint64 {
		t.Fatal(result, err)
	}
	for _, bad := range []string{"-1", "1.5", "18446744073709551616", "NaN"} {
		if _, err := parse([]byte(strings.Replace(sample, "18446744073709551615", bad, 1))); err == nil {
			t.Fatal(bad)
		}
	}
}

func TestInvalidImpact(t *testing.T) {
	identity := ResourceIdentity{Kind: "thread", Scope: "node-a", OpaqueID: []byte("42:43"), Generation: 7}
	filter := &ImpactFilter{Resource: identity}
	config, _ := (Config{}).checked()
	for _, opts := range []Options{
		{Impact: filter}, {Mode: Derive, Impact: &ImpactFilter{}},
		{Mode: Derive, Impact: filter, InputKind: ImpactPB},
		{Mode: Derive, Impact: filter, Window: new(uint32)},
		{Mode: Derive, Impact: filter, Target: &EventID{"a", 1}},
		{Mode: Derive, Impact: &ImpactFilter{Resource: identity, InputCutoffNS: -1}},
	} {
		if _, err := prepare(t.Context(), opts, config); !errors.Is(err, Invalid) {
			t.Fatalf("accepted invalid impact filter %+v (%v)", opts, err)
		}
	}
}

func cliFixture(t *testing.T, body string, config Config) (*CLI, string) {
	t.Helper()
	dir := t.TempDir()
	binary := filepath.Join(dir, "reader with spaces")
	path := filepath.Join(dir, "input ; spaces")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\n"+body+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("input"), 0600); err != nil {
		t.Fatal(err)
	}
	cli, err := NewCLI(binary, config)
	if err != nil {
		t.Fatal(err)
	}
	return cli, path
}

func TestProcessIsolation(t *testing.T) {
	cli, path := cliFixture(t, `[ "$1" = analyze ] && [ "$2" = --input-fd ] && [ "$3" = 3 ] || exit 3
[ "$4" = --max-input-bytes ] && [ "$5" = 4294967296 ] || exit 3
file="${0%/*}/input ; spaces"
mv "$file" "$file.old" && printf "replaced" > "$file" || exit 4
[ "$(cat <&3)" = input ] || exit 5
printf '%s' '`+sample+`'`, Config{})
	if _, err := cli.AnalyzeFile(t.Context(), path, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := cli.AnalyzeFile(t.Context(), path, Options{Target: &EventID{"w", 1}}); !errors.Is(err, Invalid) {
		t.Fatal(err)
	}
	capped, file := cliFixture(t, `printf 'too much output'`, Config{MaxResultBytes: 4})
	if _, err := capped.AnalyzeFile(t.Context(), file, Options{}); !errors.Is(err, Limit) {
		t.Fatal(err)
	}
	slow, file := cliFixture(t, "sleep 5", Config{})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := slow.AnalyzeFile(ctx, file, Options{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestLimits(t *testing.T) {
	if _, err := NewCLI("not-absolute", Config{}); !errors.Is(err, Invalid) {
		t.Fatal(err)
	}
	if _, err := NewCLI("/bin/sh", Config{MaxInflight: 65}); !errors.Is(err, Invalid) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cfg, _ := Config{}.checked()
	if _, err := prepare(ctx, Options{}, cfg); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	req, err := prepare(t.Context(), Options{Timeout: 90 * time.Second}, cfg)
	if err != nil || req.TimeoutMS != 30000 {
		t.Fatal(req, err)
	}
}
