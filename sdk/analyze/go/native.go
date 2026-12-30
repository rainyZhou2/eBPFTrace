//go:build cgo && etrace_native

// SPDX-License-Identifier: Apache-2.0
package etrace

/*
#cgo pkg-config: etrace-analyze
#include <etrace_analyze.h>
*/
import "C"

import (
	"context"
	"encoding/json"
	"os"
	"runtime"
	"sync"
	"time"
	"unsafe"
)

// Analyzer can be shared. Close prevents new requests and waits for existing calls.
type Analyzer struct {
	mu     sync.RWMutex
	handle *C.et_ctx
	cfg    Config
}

func New(config Config) (*Analyzer, error) {
	cfg, err := config.checked()
	if err != nil {
		return nil, err
	}
	if C.et_abi_version() != 1 {
		return nil, Unsupported
	}
	native := C.et_config_v1{struct_size: C.sizeof_et_config_v1, abi_version: 1,
		max_input_bytes: C.uint64_t(cfg.MaxInputBytes), max_result_bytes: C.uint64_t(cfg.MaxResultBytes),
		max_inflight: C.uint32_t(cfg.MaxInflight)}
	var handle *C.et_ctx
	if code := C.et_ctx_create_v1(&native, &handle); code != 0 {
		return nil, Code(code)
	}
	return &Analyzer{handle: handle, cfg: cfg}, nil
}

func (a *Analyzer) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.handle != nil {
		C.et_ctx_release_v1(a.handle)
		a.handle = nil
	}
	return nil
}

func view(data []byte) C.et_view {
	return C.et_view{data: (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(data))), size: C.size_t(len(data))}
}

func (a *Analyzer) AnalyzeFile(ctx context.Context, path string, opts Options) (*Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := openFile(path, a.cfg.MaxInputBytes)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return a.run(ctx, f, nil, opts)
}

func (a *Analyzer) AnalyzeBytes(ctx context.Context, data []byte, opts Options) (*Result, error) {
	if uint64(len(data)) > a.cfg.MaxInputBytes {
		return nil, Limit
	}
	return a.run(ctx, nil, data, opts)
}

func (a *Analyzer) run(ctx context.Context, f *os.File, input []byte, opts Options) (*Result, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.handle == nil {
		return nil, os.ErrClosed
	}
	req, err := prepare(ctx, opts, a.cfg)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(req.TimeoutMS)*time.Millisecond)
	defer cancel()
	payload, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	var handle *C.et_request
	code := C.et_request_create_v1(a.handle, view(payload), &handle)
	runtime.KeepAlive(payload)
	if code != 0 {
		return nil, Code(code)
	}
	defer C.et_request_release_v1(handle)
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { C.et_request_cancel_v1(handle); close(done) })
	defer func() {
		if !stop() {
			<-done
		}
	}()
	var out C.et_buffer
	defer C.et_buffer_free_v1(&out)
	if f != nil {
		code = C.et_analyze_fd_v1(handle, C.int(f.Fd()), &out)
		runtime.KeepAlive(f)
	} else {
		code = C.et_analyze_bytes_v1(handle, view(input), &out)
		runtime.KeepAlive(input)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if code != 0 {
		return nil, Code(code)
	}
	if uint64(out.size) > a.cfg.MaxResultBytes {
		return nil, Limit
	}
	if out.data == nil {
		return nil, Internal
	}
	return parse(C.GoBytes(unsafe.Pointer(out.data), C.int(out.size)))
}
