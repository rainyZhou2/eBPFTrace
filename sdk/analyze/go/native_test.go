//go:build cgo && etrace_native

// SPDX-License-Identifier: Apache-2.0
package etrace

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

func TestNativeArchive(t *testing.T) {
	path := os.Getenv("ETRACE_TEST_ARCHIVE")
	if path == "" {
		t.Fatal("ETRACE_TEST_ARCHIVE must point to the pinned wait.etrace")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	analyzer, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer analyzer.Close()
	result, err := analyzer.AnalyzeFile(t.Context(), path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != Partial || result.ProvenanceVerified || result.Target == nil || result.Target.SourceInstance != "a-offcpu" ||
		result.Metrics["thread_blocked_ns"] != nil || len(result.Windows) != 1 ||
		len(result.Claims) == 0 || result.Claims[0].Grade != "OBSERVED" || len(result.Claims[0].EvidenceRefs) != 1 || result.Claims[0].EvidenceRefs[0] != *result.Target {
		t.Fatalf("invalid result %v", result)
	}
	result2, err := analyzer.AnalyzeBytes(t.Context(), data, Options{})
	if err != nil || !bytes.Equal(result.Raw, result2.Raw) {
		t.Fatal(err)
	}
	if _, err := analyzer.AnalyzeBytes(t.Context(), data[:len(data)/2], Options{}); !errors.Is(err, Invalid) {
		t.Fatal(err)
	}
	if _, err := analyzer.AnalyzeBytes(t.Context(), data, Options{Mode: Derive, Target: result.Target}); err != nil {
		t.Fatal(err)
	}
	if binary := os.Getenv("ETRACE_TEST_CLI"); binary != "" {
		cli, err := NewCLI(binary, Config{})
		if err != nil {
			t.Fatal(err)
		}
		proc, err := cli.AnalyzeFile(t.Context(), path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		var canonical bytes.Buffer
		if err := json.Compact(&canonical, proc.Raw); err != nil || !bytes.Equal(result.Raw, canonical.Bytes()) {
			t.Fatal("CLI differs from ABI", err)
		}
		opts := Options{Mode: Derive, Impact: &ImpactFilter{
			Resource:      ResourceIdentity{Kind: "thread", Scope: "node-a", OpaqueID: []byte("42:43"), Generation: 7},
			InputCutoffNS: 1100000000, IncludeExposures: true,
		}}
		impact, err := analyzer.AnalyzeBytes(t.Context(), data, opts)
		if err != nil || impact.Kind != "impact" || !bytes.Contains(impact.Raw, []byte(`"input_cutoff_ns":"1100000000"`)) {
			t.Fatal("missing impact analysis", err)
		}
		proc, err = cli.AnalyzeFile(t.Context(), path, opts)
		if err != nil {
			t.Fatal(err)
		}
		canonical.Reset()
		if err := json.Compact(&canonical, proc.Raw); err != nil || !bytes.Equal(impact.Raw, canonical.Bytes()) {
			t.Fatal("CLI impact differs from ABI", err)
		}
	}
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Go(func() {
			for j := 0; j < 10; j++ {
				ctx, cancel := context.WithCancel(t.Context())
				timer := time.AfterFunc(50*time.Microsecond, cancel)
				_, err := analyzer.AnalyzeBytes(ctx, data, Options{})
				timer.Stop()
				cancel()
				if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, Busy) {
					t.Error(err)
				}
			}
		})
	}
	workers.Wait()
	analyzer.Close()
	if _, err := analyzer.AnalyzeBytes(t.Context(), data, Options{}); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
}
