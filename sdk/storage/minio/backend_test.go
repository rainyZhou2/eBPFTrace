// SPDX-License-Identifier: Apache-2.0
package minio

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBackend(t *testing.T) {
	for _, authorized := range []bool{true, false} {
		r, err := New(Scope{"job", "cluster", "capture", "snap", "server", "boot"})
		if err != nil {
			t.Fatal(err)
		}
		want := errors.New("native response")
		var calls int
		handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			task := Operation{ID: "io", Device: Device{"t", "disk", "a", "head", 2, 3}, Length: 4096}
			got := r.Backend(req.Context(), task, func(ctx context.Context) error {
				calls++
				if ctx != req.Context() {
					t.Error("context replaced")
				}
				return want
			})
			if got != want {
				t.Error("lost application status")
			}
			w.WriteHeader(http.StatusBadGateway)
		})
		bound := r.Handler(handler, func(req *http.Request) (Request, bool) {
			return Request{"request", 1, "READ"}, authorized
		})
		w := httptest.NewRecorder()
		bound.ServeHTTP(w, httptest.NewRequest("GET", "/private", nil))
		if calls != 1 || w.Code != http.StatusBadGateway {
			t.Fatal("changed request")
		}
		dir, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0700); err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dir, "device")
		if err := r.Publish(p); (err == nil) != authorized {
			t.Fatal("unsafe seal", err)
		}
		if authorized {
			data, err := os.ReadFile(p)
			if err != nil || !strings.Contains(string(data), "TARGET\tio\trequest") || strings.Contains(string(data), "private") || strings.Contains(string(data), "BIO_END") || strings.Contains(string(data), "CONFIRM") {
				t.Fatal("unbound journal")
			}
			if r.Publish(p) == nil {
				t.Fatal("overwrote journal")
			}
		}
	}
}
