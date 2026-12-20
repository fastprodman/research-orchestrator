// Package codex implements the provider interface using Codex App Server JSONL.
package codex

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
)

type rpcMessage struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Result json.RawMessage `json:"result"`
	Error  *rpcError       `json:"error"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type transportError struct {
	err error
}

func (e transportError) Error() string { return e.err.Error() }
func (e transportError) Unwrap() error { return e.err }
func (e transportError) Fatal() bool   { return true }

func (e *rpcError) Error() string {
	return fmt.Sprintf("app server RPC error %d: %s", e.Code, e.Message)
}

type client struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	writeMu sync.Mutex
	mu      sync.Mutex
	pending map[string]chan rpcMessage
	done    chan struct{}
	seq     atomic.Uint64
}

func startClient(ctx context.Context, binary, cwd string, args []string, env []string) (*client, error) {
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir, cmd.Env, cmd.Stderr = cwd, env, io.Discard
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		stdin.Close()
		return nil, err
	}
	c := &client{cmd: cmd, stdin: stdin, pending: make(map[string]chan rpcMessage), done: make(chan struct{})}
	if err := cmd.Start(); err != nil {
		stdin.Close()
		return nil, err
	}
	go c.read(stdout)
	return c, nil
}

func (c *client) read(stdout io.Reader) {
	defer close(c.done)
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64*1024), 32*1024*1024)
	for scanner.Scan() {
		var msg rpcMessage
		if json.Unmarshal(scanner.Bytes(), &msg) != nil {
			// A corrupt transport cannot be safely reconciled while still
			// scheduling work on the same connection.
			_ = c.cmd.Process.Kill()
			return
		}
		if msg.Method != "" {
			// Requests from the server may ask about approvals or tools. The
			// local research runtime grants no interactive capabilities.
			if len(msg.ID) != 0 && string(msg.ID) != "null" {
				request := map[string]any{"id": msg.ID, "error": map[string]any{
					"code": -32601, "message": "interactive server request denied by orchestrator",
				}}
				go func() { _ = c.write(request) }()
			}
			continue
		}
		c.mu.Lock()
		ch := c.pending[string(msg.ID)]
		c.mu.Unlock()
		if ch != nil {
			select {
			case ch <- msg:
			default:
			}
		}
	}
}

func (c *client) write(value any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return json.NewEncoder(c.stdin).Encode(value)
}

func (c *client) call(ctx context.Context, method string, params any, result any) error {
	id := c.seq.Add(1)
	key := fmt.Sprint(id)
	ch := make(chan rpcMessage, 1)
	c.mu.Lock()
	c.pending[key] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, key)
		c.mu.Unlock()
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	written := make(chan error, 1)
	go func() {
		written <- c.write(map[string]any{"id": id, "method": method, "params": params})
	}()
	select {
	case err := <-written:
		if err != nil {
			return transportError{err}
		}
	case <-ctx.Done():
		_ = c.cmd.Process.Kill()
		return transportError{fmt.Errorf("app server write timed out: %w", ctx.Err())}
	case <-c.done:
		return transportError{errors.New("Codex App Server disconnected")}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return transportError{errors.New("Codex App Server disconnected")}
	case msg := <-ch:
		if msg.Error != nil {
			return msg.Error
		}
		if result == nil {
			return nil
		}
		return json.Unmarshal(msg.Result, result)
	}
}

func (c *client) close() error {
	_ = c.stdin.Close()
	if c.cmd.Process != nil {
		_ = c.cmd.Process.Kill()
	}
	err := c.cmd.Wait()
	// Closing an app server deliberately terminates its process.
	var exit *exec.ExitError
	if errors.As(err, &exit) || errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}
