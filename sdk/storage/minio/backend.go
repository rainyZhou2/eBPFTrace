// SPDX-License-Identifier: Apache-2.0
package minio

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// Request contains only values resolved by authenticated server middleware.
type Request struct {
	ID        string
	Attempt   uint64
	Operation string
}

type Operation struct {
	ID             string
	Device         Device
	Offset, Length uint64
	Buffered       bool
	RetryOf        string
	BackoffNS      uint64
}

type requestScope struct{ recorder *Recorder }

func resolve(req *http.Request, identify func(*http.Request) (Request, bool)) (request Request, ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	request, ok = identify(req)
	return request, ok && token.MatchString(request.ID) && request.Attempt != 0 &&
		(request.Operation == "READ" || request.Operation == "WRITE")
}

// Handler must run after authentication and wire ID assignment, scoped to one active capture.
func (r *Recorder) Handler(next http.Handler, identify func(*http.Request) (Request, bool)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if binding, ok := resolve(req, identify); ok {
			req = req.WithContext(context.WithValue(req.Context(), requestScope{r}, binding))
		} else {
			r.reject()
		}
		next.ServeHTTP(w, req)
	})
}

// Backend runs at the chosen local disk. Only device callbacks can establish completion.
func (r *Recorder) Backend(ctx context.Context, op Operation, execute func(context.Context) error) error {
	binding, ok := ctx.Value(requestScope{r}).(Request)
	if !ok {
		r.reject()
	} else {
		r.Open(op.ID, binding.ID, binding.Attempt, op.Device, op.Offset, op.Length, binding.Operation,
			op.Buffered, op.RetryOf, op.BackoffNS)
	}
	return execute(ctx)
}

func (r *Recorder) SubmitPages(bio Ref, offset, length, ns uint64, pages ...Ref) bool {
	if len(pages) == 0 || len(pages) > 64 {
		return r.reject()
	}
	fields := []any{"BIO_PAGES", bio.ID, bio.Generation, offset, length, ns}
	for _, p := range pages {
		fields = append(fields, p.ID, p.Generation)
	}
	return r.append(fields...)
}

// Publish seals a quiescent recorder in a dedicated, private spool without replacing prior evidence.
func (r *Recorder) Publish(path string) (err error) {
	dir, name := filepath.Dir(path), filepath.Base(path)
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return err
	}
	if !filepath.IsAbs(path) || resolved != dir || !token.MatchString(name) || name == "." || name == ".." || strings.HasSuffix(name, ".pending") {
		return errors.New("invalid capture path")
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, parent.Close()) }()
	info, err := parent.Stat()
	if err != nil {
		return err
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !ok || int(owner.Uid) != os.Geteuid() || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errors.New("untrusted capture directory")
	}
	pending := path + ".pending"
	f, err := os.OpenFile(pending, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	err = r.Seal(f)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = os.Link(pending, path); err != nil {
		return err
	}
	if err = os.Remove(pending); err != nil {
		return err
	}
	return parent.Sync()
}
