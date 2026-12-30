// SPDX-License-Identifier: Apache-2.0
package etrace

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

// CLI runs one isolated analyzer subprocess per accepted file. Use an installed absolute binary path.
type CLI struct {
	path  string
	cfg   Config
	slots chan struct{}
}

func NewCLI(path string, config Config) (*CLI, error) {
	cfg, err := config.checked()
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(path) {
		return nil, Invalid
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode()&0111 == 0 {
		return nil, Denied
	}
	return &CLI{path, cfg, make(chan struct{}, cfg.MaxInflight)}, nil
}

type boundedWriter struct {
	data     bytes.Buffer
	max      int
	cancel   context.CancelFunc
	exceeded bool
}

func (w *boundedWriter) Write(p []byte) (int, error) {
	if len(p) > w.max-w.data.Len() {
		w.exceeded = true
		w.cancel()
		return 0, Limit
	}
	return w.data.Write(p)
}

func (c *CLI) AnalyzeFile(ctx context.Context, path string, opts Options) (*Result, error) {
	req, err := prepare(ctx, opts, c.cfg)
	if err != nil {
		return nil, err
	}
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	default:
		return nil, Busy
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(req.TimeoutMS)*time.Millisecond)
	defer cancel()
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	input, err := openFile(path, c.cfg.MaxInputBytes)
	if err != nil {
		return nil, err
	}
	defer input.Close()

	args := []string{"analyze", "--input-fd", "3", "--max-input-bytes", strconv.FormatUint(c.cfg.MaxInputBytes, 10),
		"--format", "json", "--input-kind", req.InputKind,
		"--timeout-ms", strconv.FormatInt(req.TimeoutMS, 10)}
	if req.Mode == Derive {
		args = append(args, "--derive")
	}
	if req.Window != nil {
		args = append(args, "--window", strconv.FormatUint(uint64(*req.Window), 10))
	}
	if req.Target != nil || req.Impact != nil {
		flag, value := "--target", any(req.Target)
		if req.Impact != nil {
			flag, value = "--impact", req.Impact
		}
		filter, err := os.CreateTemp("", "etrace-query-*")
		if err != nil {
			return nil, err
		}
		defer os.Remove(filter.Name())
		if err := errors.Join(json.NewEncoder(filter).Encode(value), filter.Close()); err != nil {
			return nil, err
		}
		args = append(args, flag, filter.Name())
	}
	cmd := exec.CommandContext(ctx, c.path, args...)
	cmd.ExtraFiles = []*os.File{input}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = time.Second
	output := &boundedWriter{max: int(c.cfg.MaxResultBytes), cancel: cancel}
	diagnostic := &boundedWriter{max: 64 << 10, cancel: cancel}
	cmd.Stdout, cmd.Stderr = output, diagnostic
	err = cmd.Run()
	if output.exceeded || diagnostic.exceeded {
		return nil, Limit
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, fmt.Errorf("etrace analyze: %w", err)
	}
	return parse(output.data.Bytes())
}
