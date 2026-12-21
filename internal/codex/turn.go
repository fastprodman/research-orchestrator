package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"research-orchestrator/internal/model"
)

type item struct {
	Type     string `json:"type"`
	Phase    string `json:"phase"`
	Text     string `json:"text"`
	ClientID string `json:"clientId"`
}

type turn struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Items  []item `json:"items"`
	Error  *struct {
		Message string          `json:"message"`
		Info    json.RawMessage `json:"codexErrorInfo"`
	} `json:"error"`
}

func (r *Runtime) Run(ctx context.Context, req model.RunRequest, checkpoint func(threadID, turnID string) error) (model.RunResult, error) {
	result := model.RunResult{ThreadID: req.Task.ThreadID, TurnID: req.Task.TurnID}
	if result.ThreadID != "" {
		return r.recover(ctx, req, result, checkpoint)
	}
	if req.ReconcileOnly {
		return result, errors.New("generation unavailable during reconciliation")
	}
	if err := r.checkConfig(ctx, req.WorkDir); err != nil {
		return result, err
	}
	if err := r.checkAccount(ctx); err != nil {
		return result, err
	}
	webSearch := req.WebSearch
	if webSearch == "" {
		webSearch = "cached"
	}
	var start struct {
		Thread struct {
			ID string `json:"id"`
		} `json:"thread"`
	}
	// No shell, browser, connector, plugin or MCP tools are enabled. The
	// orchestrator supplies only the task context and receives text results.
	params := map[string]any{
		"model": req.Role.Model, "modelProvider": "openai", "serviceTier": "default",
		"cwd": req.WorkDir, "approvalPolicy": "never", "sandbox": "read-only",
		"developerInstructions": req.Role.Instructions, "ephemeral": false,
		"config": map[string]any{"web_search": webSearch},
	}
	if err := r.client.call(ctx, "thread/start", params, &start); err != nil {
		return result, fmt.Errorf("start thread: %w", err)
	}
	if start.Thread.ID == "" {
		return result, errors.New("app server returned an empty thread ID")
	}
	result.ThreadID = start.Thread.ID
	if err := checkpoint(result.ThreadID, ""); err != nil {
		return result, err
	}
	var started struct {
		Turn turn `json:"turn"`
	}
	turnParams := map[string]any{
		"threadId":            result.ThreadID,
		"input":               []any{map[string]any{"type": "text", "text": req.Prompt, "text_elements": []any{}}},
		"clientUserMessageId": attemptID(req),
		"serviceTierForTurn":  "default",
	}
	if req.Role.Effort != "" {
		turnParams["effort"] = req.Role.Effort
	}
	if len(req.Schema) != 0 {
		turnParams["outputSchema"] = req.Schema
	}
	if ctx.Err() != nil {
		return result, model.InterruptedError{Cause: stopCause(ctx)}
	}
	if err := r.client.call(ctx, "turn/start", turnParams, &started); err != nil {
		// Once turn/start was sent the request may have been accepted even
		// without a response. Stop admission until persisted history is checked.
		return result, transportError{fmt.Errorf("start turn (reconcile saved thread before retry): %w", err)}
	}
	if started.Turn.ID == "" {
		return result, transportError{errors.New("app server returned an empty turn ID")}
	}
	result.TurnID = started.Turn.ID
	if err := checkpoint(result.ThreadID, result.TurnID); err != nil {
		_, _ = r.stopTurn(result, "checkpoint failure")
		return result, err
	}
	return r.await(ctx, result)
}

func attemptID(req model.RunRequest) string {
	return fmt.Sprintf("%s/%s/%d", req.ProjectID, req.Task.ID, req.Task.Attempts)
}

// Persisted history is the source of truth after a disconnect. Never resend
// turn/start on a recovered thread, even if an earlier response was lost.
func (r *Runtime) recover(ctx context.Context, req model.RunRequest, result model.RunResult, checkpoint func(string, string) error) (model.RunResult, error) {
	turns, err := r.listTurns(ctx, result.ThreadID)
	if err != nil {
		return result, err
	}
	if result.TurnID == "" {
		for _, t := range turns {
			for _, i := range t.Items {
				if i.Type == "userMessage" && i.ClientID == attemptID(req) {
					if result.TurnID != "" && result.TurnID != t.ID {
						return result, errors.New("multiple turns match saved execution attempt")
					}
					result.TurnID = t.ID
				}
			}
		}
		if result.TurnID == "" {
			return result, errors.New("saved thread has no identifiable turn; inspect before explicitly restarting the execution")
		}
		if err := checkpoint(result.ThreadID, result.TurnID); err != nil {
			return result, err
		}
	}
	for _, t := range turns {
		if t.ID == result.TurnID && t.Status == "inProgress" {
			// A restarted process may need to load the persisted thread before
			// it can reconcile or interrupt its last turn. Resume is read-only
			// with respect to generation: it does not start a new turn.
			if err := r.checkConfig(ctx, req.WorkDir); err != nil {
				return result, err
			}
			if err := r.client.call(ctx, "thread/resume", map[string]any{
				"threadId": result.ThreadID, "excludeTurns": true,
				"cwd": req.WorkDir, "approvalPolicy": "never", "sandbox": "read-only",
				"modelProvider": "openai", "serviceTier": "default",
			}, nil); err != nil {
				return result, fmt.Errorf("resume saved thread: %w", err)
			}
			if req.ReconcileOnly {
				return r.stopTurn(result, "quota")
			}
			break
		}
	}
	return r.await(ctx, result)
}

func (r *Runtime) listTurns(ctx context.Context, threadID string) ([]turn, error) {
	var response struct {
		Data []turn `json:"data"`
	}
	err := r.client.call(ctx, "thread/turns/list", map[string]any{
		"threadId": threadID, "limit": 20, "sortDirection": "desc", "itemsView": "full",
	}, &response)
	return response.Data, err
}

func (r *Runtime) await(ctx context.Context, result model.RunResult) (model.RunResult, error) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		turns, err := r.listTurns(ctx, result.ThreadID)
		if err != nil {
			if ctx.Err() != nil {
				return r.stopTurn(result, stopCause(ctx))
			}
			var fatal interface{ Fatal() bool }
			if errors.As(err, &fatal) && fatal.Fatal() {
				return result, err
			}
			// Retry status reads until the task deadline. A lost read response
			// must not free a concurrency slot while the turn may still run.
		}
		for _, t := range turns {
			if t.ID != result.TurnID {
				continue
			}
			switch t.Status {
			case "completed":
				result.Text = finalText(t.Items)
				if result.Text == "" {
					return result, errors.New("completed turn contains no final assistant message")
				}
				return result, nil
			case "interrupted":
				result.Text = partialText(t.Items)
				return result, model.InterruptedError{Cause: "provider"}
			case "failed":
				message := t.Status
				if t.Error != nil {
					if cause := retryCause(t.Error.Info); cause != "" {
						result.Text = partialText(t.Items)
						return result, model.InterruptedError{Cause: cause}
					}
					message += ": " + t.Error.Message
				}
				return result, fmt.Errorf("Codex turn %s", message)
			}
		}
		select {
		case <-ctx.Done():
			return r.stopTurn(result, stopCause(ctx))
		case <-ticker.C:
		}
	}
}

func retryCause(raw json.RawMessage) string {
	var code string
	if json.Unmarshal(raw, &code) != nil {
		var details map[string]json.RawMessage
		if json.Unmarshal(raw, &details) != nil || len(details) != 1 {
			return ""
		}
		for name := range details {
			code = name
		}
	}
	switch code {
	case "usageLimitExceeded", "rateLimitExceeded":
		return "provider quota"
	case "serverOverloaded", "internalServerError", "httpConnectionFailed", "responseStreamConnectionFailed", "responseStreamDisconnected", "responseTooManyFailedAttempts":
		return "provider"
	}
	return ""
}

func stopCause(ctx context.Context) string {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "timeout"
	}
	return "controller stopped"
}

func (r *Runtime) stopTurn(result model.RunResult, cause string) (model.RunResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	interruptErr := r.client.call(ctx, "turn/interrupt", map[string]string{
		"threadId": result.ThreadID, "turnId": result.TurnID,
	}, nil)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		turns, err := r.listTurns(ctx, result.ThreadID)
		if err == nil {
			for _, t := range turns {
				if t.ID != result.TurnID {
					continue
				}
				switch t.Status {
				case "completed":
					result.Text = finalText(t.Items)
					if result.Text == "" {
						return result, errors.New("completed turn contains no final assistant message")
					}
					return result, nil
				case "interrupted":
					result.Text = partialText(t.Items)
					return result, model.InterruptedError{Cause: cause}
				case "failed":
					return result, errors.New("turn failed during interruption")
				}
			}
		}
		select {
		case <-ctx.Done():
			if interruptErr != nil {
				return result, transportError{fmt.Errorf("unconfirmed interruption: %w", interruptErr)}
			}
			return result, transportError{fmt.Errorf("unconfirmed interruption: %w", ctx.Err())}
		case <-ticker.C:
		}
	}
}

func partialText(items []item) string {
	var messages []string
	for _, entry := range items {
		if entry.Type == "agentMessage" && entry.Text != "" {
			messages = append(messages, entry.Text)
		}
	}
	return strings.Join(messages, "\n")
}

func finalText(items []item) string {
	var final, legacy []string
	for _, i := range items {
		if i.Type != "agentMessage" || strings.TrimSpace(i.Text) == "" {
			continue
		}
		switch i.Phase {
		case "final_answer":
			final = append(final, i.Text)
		case "":
			legacy = append(legacy, i.Text)
		}
	}
	if len(final) != 0 {
		return strings.Join(final, "\n")
	}
	if len(legacy) != 0 {
		return legacy[len(legacy)-1]
	}
	return ""
}
