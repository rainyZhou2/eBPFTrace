// SPDX-License-Identifier: Apache-2.0
package minio

import (
	"bytes"
	"os"
	"testing"
)

func TestRecorder(t *testing.T) {
	r, err := New(Scope{"job", "cluster", "capture", "snap", "server", "boot"})
	if err != nil {
		t.Fatal(err)
	}
	ref := Ref{"bio", 11}
	if !r.Open("io", "request", 1, Device{"t", "disk", "a", "head", 2, 3}, 0, 4096, "READ", false, "", 0) ||
		!r.Submit(ref, 0, 4096, 20, "io") || !r.Dispatch(ref, 22) ||
		!r.Complete(ref, 70, "SATISFIED", 4096) || !r.Confirm("io", 75) {
		t.Fatal("lost callback")
	}
	var b bytes.Buffer
	if err := r.Seal(&b); err != nil {
		t.Fatal(err)
	}
	if r.Seal(&b) == nil {
		t.Fatal("repeated publication")
	}
	if path := os.Getenv("ETRACE_TEST_DEVICE_JOURNAL"); path != "" {
		out, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := out.Write(b.Bytes()); err != nil {
			t.Error(err)
		}
		if err := out.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
func TestReject(t *testing.T) {
	r, err := New(Scope{"job", "cluster", "capture", "snap", "server", "boot"})
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if !r.Confirm("io", 1) || r.Dirty("/path", Ref{"page", 1}, 0, 1, 4) || r.Seal(&b) == nil {
		t.Fatal("failed callback did not block publication")
	}
}
