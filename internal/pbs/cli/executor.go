// Package cli reads PBS state and updates managed child vnodes using local PBS tools.
package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"pbs-next-controller/internal/pbs"
)

type Client struct {
	binDir  string
	workers map[string]string
	run     func(context.Context, string, ...string) ([]byte, error)
}

var _ pbs.AllocationReader = (*Client)(nil)
var _ pbs.NodeAdmin = (*Client)(nil)

func NewClient(binDir, mappingFile string) (*Client, error) {
	if binDir == "" {
		return nil, fmt.Errorf("PBS_BIN_DIR must name a directory")
	}
	binDir, err := filepath.Abs(binDir)
	if err != nil {
		return nil, fmt.Errorf("resolve PBS_BIN_DIR: %w", err)
	}
	workers, err := readMapping(mappingFile)
	if err != nil {
		return nil, err
	}
	return &Client{binDir: binDir, workers: workers, run: runCommand}, nil
}

func (c *Client) command(ctx context.Context, tool string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	return c.run(ctx, filepath.Join(c.binDir, tool), args...)
}

func runCommand(ctx context.Context, path string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.WaitDelay = time.Second
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Start(); err != nil {
		return nil, errors.Join(pbs.ErrNotStarted, err)
	}
	err := cmd.Wait()
	if err == nil {
		return stdout.Bytes(), nil
	}
	tool := filepath.Base(path)
	if ctx.Err() != nil {
		return nil, fmt.Errorf("%s: %w", tool, ctx.Err())
	}
	diagnostic := strings.TrimSpace(stderr.String())
	if len(diagnostic) > 1024 {
		diagnostic = diagnostic[:1024] + "..."
	}
	detail := fmt.Errorf("%s: %w: %s", tool, err, diagnostic)
	msg := strings.ToLower(diagnostic)
	switch {
	case strings.Contains(msg, "unauthorized"), strings.Contains(msg, "permission denied"), strings.Contains(msg, "bad uid"), strings.Contains(msg, "not authorized"):
		return nil, errors.Join(pbs.ErrPermission, detail)
	case tool == "qstat" && strings.Contains(msg, "unknown job id"):
		return nil, errors.Join(pbs.ErrNotFound, detail)
	}
	return nil, detail
}
