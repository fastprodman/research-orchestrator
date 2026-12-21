package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"reflect"
	"testing"
	"time"

	"research-orchestrator/internal/model"
)

func pointer[T any](value T) *T {
	return &value
}

func validRateLimits() rateLimits {
	return rateLimits{
		OrdinaryAllowed: pointer(true),
		AccountID:       pointer("sample-account-id"),
		RateLimits: snapshot{
			LimitID: "codex",
			Primary: &limitWindow{
				UsedPercent:     pointer(15.0),
				ResetsAt:        pointer(time.Now().Add(time.Hour).Unix()),
				DurationMinutes: pointer(300),
			},
		},
	}
}

func TestNormalizeUsageRequiresOrdinaryAllowanceAndWindows(t *testing.T) {
	tests := []struct {
		name        string
		change      func(*rateLimits)
		wantAllowed bool
		wantErr     bool
	}{
		{name: "known allowance", wantAllowed: true},
		{name: "unknown allowance", change: func(r *rateLimits) { r.OrdinaryAllowed = nil }},
		{name: "denied allowance", change: func(r *rateLimits) { r.OrdinaryAllowed = pointer(false) }},
		{name: "no windows", change: func(r *rateLimits) { r.RateLimits.Primary = nil }},
		{name: "missing percentage", change: func(r *rateLimits) { r.RateLimits.Primary.UsedPercent = nil }, wantErr: true},
		{name: "missing reset", change: func(r *rateLimits) { r.RateLimits.Primary.ResetsAt = nil }, wantErr: true},
		{name: "missing duration", change: func(r *rateLimits) { r.RateLimits.Primary.DurationMinutes = nil }, wantErr: true},
		{name: "invalid duration", change: func(r *rateLimits) { r.RateLimits.Primary.DurationMinutes = pointer(-1) }, wantErr: true},
		{name: "negative percentage", change: func(r *rateLimits) { r.RateLimits.Primary.UsedPercent = pointer(-1.0) }, wantErr: true},
		{name: "percentage above 100", change: func(r *rateLimits) { r.RateLimits.Primary.UsedPercent = pointer(100.01) }, wantErr: true},
		{name: "NaN percentage", change: func(r *rateLimits) { r.RateLimits.Primary.UsedPercent = pointer(math.NaN()) }, wantErr: true},
		{name: "infinite percentage", change: func(r *rateLimits) { r.RateLimits.Primary.UsedPercent = pointer(math.Inf(1)) }, wantErr: true},
		{name: "spend limit", change: func(r *rateLimits) { r.RateLimits.SpendLimit = pointer(true) }},
		{name: "reached limit", change: func(r *rateLimits) { r.RateLimits.ReachedType = pointer("primary") }},
		{name: "purchased credits", change: func(r *rateLimits) { r.RateLimits.Credits = &credits{HasCredits: true} }},
		{name: "unlimited credits", change: func(r *rateLimits) { r.RateLimits.Credits = &credits{Unlimited: true} }},
		{name: "positive credit balance", change: func(r *rateLimits) { r.RateLimits.Credits = &credits{Balance: pointer("0.01")} }},
		{name: "malformed credit balance", change: func(r *rateLimits) { r.RateLimits.Credits = &credits{Balance: pointer("unknown")} }},
		{name: "zero credit balance", change: func(r *rateLimits) { r.RateLimits.Credits = &credits{Balance: pointer("0")} }, wantAllowed: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			limits := validRateLimits()
			if test.change != nil {
				test.change(&limits)
			}
			usage, err := normalizeUsage(limits)
			if (err != nil) != test.wantErr {
				t.Fatalf("normalizeUsage error=%v, wantErr=%t", err, test.wantErr)
			}
			if usage.Allowed != test.wantAllowed {
				t.Errorf("Allowed=%t, want %t", usage.Allowed, test.wantAllowed)
			}
		})
	}
}

func TestNormalizeUsageCombinesQuotaWindowsConservatively(t *testing.T) {
	limits := validRateLimits()
	now := time.Now()
	earliestReset := now.Add(30 * time.Minute).Unix()
	limits.ByID = map[string]snapshot{
		"codex": {
			LimitID: "codex",
			Primary: &limitWindow{UsedPercent: pointer(85.0), ResetsAt: pointer(earliestReset), DurationMinutes: pointer(300)},
			Secondary: &limitWindow{
				UsedPercent: pointer(20.0), ResetsAt: pointer(now.Add(7 * 24 * time.Hour).Unix()), DurationMinutes: pointer(10080),
			},
		},
		"other": {
			LimitID: "other",
			Primary: &limitWindow{UsedPercent: pointer(30.0), ResetsAt: pointer(now.Add(time.Hour).Unix()), DurationMinutes: pointer(300)},
		},
	}
	usage, err := normalizeUsage(limits)
	if err != nil || !usage.Allowed || len(usage.Windows) != 3 {
		t.Fatalf("usage=%+v, err=%v", usage, err)
	}
	want := map[string]float64{"codex/0": 85, "codex/1": 20, "other/0": 30}
	for _, window := range usage.Windows {
		if percent, ok := want[window.Name]; !ok || percent != window.UsedPercent {
			t.Errorf("unexpected window %+v", window)
		}
		delete(want, window.Name)
		if window.Name == "codex/0" && window.ResetsAt.Unix() != earliestReset {
			t.Errorf("duplicate window reset=%s, want earliest %s", window.ResetsAt, time.Unix(earliestReset, 0))
		}
	}
	if len(want) != 0 {
		t.Errorf("missing windows: %v", want)
	}
	if usage.AccountID == "sample-account-id" || len(usage.AccountID) != 64 || usage.Windows[0].DurationMinutes != 300 {
		t.Error("account fingerprint or duration missing")
	}
}

func TestQuotaIdentityFallback(t *testing.T) {
	user, email, workspace := "user-123", "Test@Example.com", "workspace-1"
	identity := chatGPTIdentity(&user, &email, &workspace)
	if len(identity) != 64 || identity != chatGPTIdentity(&user, nil, &workspace) || identity == chatGPTIdentity(&user, &email, nil) {
		t.Fatal("user identity fingerprint is unstable or not workspace-specific")
	}
	if chatGPTIdentity(nil, &email, &workspace) != chatGPTIdentity(nil, pointer("test@example.com"), &workspace) || chatGPTIdentity(nil, nil, nil) != "" {
		t.Fatal("email identity fallback is unstable or accepts missing identity")
	}
}

func TestNormalizeUsageRejectsConflictingQuotaIDs(t *testing.T) {
	limits := validRateLimits()
	limits.ByID = map[string]snapshot{"other": limits.RateLimits}
	if _, err := normalizeUsage(limits); err == nil {
		t.Fatal("conflicting quota IDs accepted")
	}
}

func TestFinalText(t *testing.T) {
	tests := []struct {
		name  string
		items []item
		want  string
	}{
		{
			name: "final answer over commentary",
			items: []item{
				{Type: "agentMessage", Phase: "commentary", Text: "planning"},
				{Type: "agentMessage", Phase: "final_answer", Text: "first"},
				{Type: "agentMessage", Phase: "final_answer", Text: "second"},
				{Type: "userMessage", Text: "prompt"},
			},
			want: "first\nsecond",
		},
		{
			name: "legacy unphased messages",
			items: []item{
				{Type: "agentMessage", Text: "earlier"},
				{Type: "agentMessage", Text: "latest"},
			},
			want: "latest",
		},
		{
			name: "no final result",
			items: []item{
				{Type: "agentMessage", Phase: "commentary", Text: "working"},
				{Type: "agentMessage", Phase: "partial_answer", Text: "unfinished"},
				{Type: "agentMessage", Phase: "final_answer", Text: " \n"},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := finalText(test.items); got != test.want {
				t.Errorf("finalText=%q, want %q", got, test.want)
			}
		})
	}
}

type fakeRequest struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

type fakeStep struct {
	method string
	result any
	check  func(fakeRequest) error
}

// Use an in-memory duplex connection for realistic JSON-RPC I/O without
// launching Codex or accessing network/account resources.
func scriptedRuntime(t *testing.T, steps []fakeStep) (*Runtime, func()) {
	t.Helper()
	left, right := net.Pipe()
	c := &client{
		stdin: left, done: make(chan struct{}),
		pending: make(map[string]chan rpcMessage),
	}
	go c.read(left)
	finished := make(chan error, 1)
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		decoder, encoder := json.NewDecoder(right), json.NewEncoder(right)
		for _, step := range steps {
			var request fakeRequest
			if err := decoder.Decode(&request); err != nil {
				finished <- fmt.Errorf("await %s: %w", step.method, err)
				return
			}
			if request.Method != step.method {
				finished <- fmt.Errorf("got RPC %q, want %q", request.Method, step.method)
				return
			}
			if step.check != nil {
				if err := step.check(request); err != nil {
					finished <- err
					return
				}
			}
			if err := encoder.Encode(map[string]any{"id": request.ID, "result": step.result}); err != nil {
				finished <- err
				return
			}
		}
		finished <- nil
		// If another call is attempted, fail it and report an unexpected RPC.
		var request fakeRequest
		if decoder.Decode(&request) == nil {
			t.Errorf("unexpected extra RPC: %s", request.Method)
			_ = right.Close()
		}
	}()
	t.Cleanup(func() {
		_ = left.Close()
		_ = right.Close()
		<-c.done
		<-serverDone
	})
	return &Runtime{client: c}, func() {
		t.Helper()
		select {
		case err := <-finished:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("fake RPC script did not finish")
		}
	}
}

func runRequest() model.RunRequest {
	return model.RunRequest{
		ProjectID: "research", Task: model.Task{ID: "task-1", Attempts: 1},
		Role:   model.Role{Model: "example-model", Effort: "medium", Instructions: "research only"},
		Prompt: "Investigate the question", WorkDir: "workspace", WebSearch: "live",
		Schema: json.RawMessage(`{"type":"object"}`),
	}
}

func completedTurn(req model.RunRequest) turn {
	return turn{
		ID: "turn-1", Status: "completed",
		Items: []item{
			{Type: "userMessage", ClientID: attemptID(req)},
			{Type: "agentMessage", Phase: "commentary", Text: "working"},
			{Type: "agentMessage", Phase: "final_answer", Text: "completed evidence"},
		},
	}
}

func freshSteps(req model.RunRequest, startedCheck func(fakeRequest) error) []fakeStep {
	return []fakeStep{
		{"config/read", map[string]any{"config": map[string]any{"model_provider": "openai"}}, nil},
		{"account/read", map[string]any{"account": map[string]any{"type": "chatgpt"}}, nil},
		{
			method: "thread/start",
			result: map[string]any{"thread": map[string]string{"id": "thread-1"}},
			check: func(r fakeRequest) error {
				var params map[string]any
				if err := json.Unmarshal(r.Params, &params); err != nil {
					return err
				}
				for key, want := range map[string]any{
					"model": req.Role.Model, "modelProvider": "openai",
					"approvalPolicy": "never", "sandbox": "read-only", "serviceTier": "default",
					"developerInstructions": req.Role.Instructions, "ephemeral": false,
				} {
					if params[key] != want {
						return fmt.Errorf("thread/start %s=%v, want %v", key, params[key], want)
					}
				}
				config, ok := params["config"].(map[string]any)
				if !ok || config["web_search"] != req.WebSearch {
					return fmt.Errorf("incorrect web-search config: %v", params["config"])
				}
				return nil
			},
		},
		{
			method: "turn/start",
			result: map[string]any{"turn": turn{ID: "turn-1", Status: "inProgress"}},
			check:  startedCheck,
		},
		{"thread/turns/list", map[string]any{"data": []turn{completedTurn(req)}}, nil},
	}
}

func TestRunFreshTurnSavesCheckpointBeforeStarting(t *testing.T) {
	req := runRequest()
	var checkpoints [][2]string
	firstCheckpoint := make(chan struct{})
	rt, verify := scriptedRuntime(t, freshSteps(req, func(r fakeRequest) error {
		select {
		case <-firstCheckpoint:
		default:
			return errors.New("turn/start requested before thread checkpoint")
		}
		var params map[string]json.RawMessage
		if err := json.Unmarshal(r.Params, &params); err != nil {
			return err
		}
		var id string
		if err := json.Unmarshal(params["clientUserMessageId"], &id); err != nil || id != attemptID(req) {
			return fmt.Errorf("turn/start client id=%q, err=%v", id, err)
		}
		if !reflect.DeepEqual(params["outputSchema"], req.Schema) {
			return fmt.Errorf("turn/start schema missing or changed: %s", params["outputSchema"])
		}
		return nil
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := rt.Run(ctx, req, func(threadID, turnID string) error {
		checkpoints = append(checkpoints, [2]string{threadID, turnID})
		if len(checkpoints) == 1 {
			close(firstCheckpoint)
		}
		return nil
	})
	verify()
	want := model.RunResult{ThreadID: "thread-1", TurnID: "turn-1", Text: "completed evidence"}
	if err != nil || got != want {
		t.Fatalf("Run=%+v, err=%v, want %+v", got, err, want)
	}
	if wantCheckpoints := [][2]string{{"thread-1", ""}, {"thread-1", "turn-1"}}; !reflect.DeepEqual(checkpoints, wantCheckpoints) {
		t.Errorf("checkpoints=%v, want %v", checkpoints, wantCheckpoints)
	}
}

func TestRunRecoversPersistedTurnByAttemptID(t *testing.T) {
	req := runRequest()
	req.Task.ThreadID = "thread-1"
	data := map[string]any{"data": []turn{completedTurn(req)}}
	rt, verify := scriptedRuntime(t, []fakeStep{
		{"thread/turns/list", data, nil},
		{"thread/turns/list", data, nil},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var checkpoints [][2]string
	got, err := rt.Run(ctx, req, func(threadID, turnID string) error {
		checkpoints = append(checkpoints, [2]string{threadID, turnID})
		return nil
	})
	verify()
	if err != nil || got.TurnID != "turn-1" || got.Text != "completed evidence" {
		t.Fatalf("recovered turn=%+v, err=%v", got, err)
	}
	if !reflect.DeepEqual(checkpoints, [][2]string{{"thread-1", "turn-1"}}) {
		t.Errorf("unexpected recovery checkpoints %v", checkpoints)
	}
}

func TestRunDoesNotRestartAmbiguousPersistedThread(t *testing.T) {
	req := runRequest()
	req.Task.ThreadID = "thread-1"
	other := req
	other.Task.Attempts++
	rt, verify := scriptedRuntime(t, []fakeStep{
		{"thread/turns/list", map[string]any{"data": []turn{completedTurn(other)}}, nil},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := rt.Run(ctx, req, func(string, string) error {
		t.Error("unexpected checkpoint for unmatched turn")
		return nil
	})
	verify()
	if err == nil || got.ThreadID != req.Task.ThreadID || got.TurnID != "" {
		t.Fatalf("ambiguous turn=%+v, err=%v", got, err)
	}
}

func TestRunRecoversKnownCompletedTurn(t *testing.T) {
	req := runRequest()
	req.Task.ThreadID, req.Task.TurnID = "thread-1", "turn-1"
	data := map[string]any{"data": []turn{completedTurn(req)}}
	rt, verify := scriptedRuntime(t, []fakeStep{
		{"thread/turns/list", data, nil},
		{"thread/turns/list", data, nil},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := rt.Run(ctx, req, func(string, string) error {
		t.Error("unexpected checkpoint for known turn")
		return nil
	})
	verify()
	if err != nil || got.Text != "completed evidence" || got.TurnID != req.Task.TurnID {
		t.Fatalf("known persisted turn=%+v, err=%v", got, err)
	}
}

func TestRunResumesActivePersistedTurnWithoutNewGeneration(t *testing.T) {
	req := runRequest()
	req.Task.ThreadID, req.Task.TurnID = "thread-1", "turn-1"
	active := completedTurn(req)
	active.Status = "inProgress"
	rt, verify := scriptedRuntime(t, []fakeStep{
		{"thread/turns/list", map[string]any{"data": []turn{active}}, nil},
		{"config/read", map[string]any{"config": map[string]any{"model_provider": "openai"}}, nil},
		{
			method: "thread/resume",
			result: map[string]any{},
			check: func(r fakeRequest) error {
				var fields map[string]any
				if err := json.Unmarshal(r.Params, &fields); err != nil {
					return err
				}
				if fields["threadId"] != req.Task.ThreadID || fields["approvalPolicy"] != "never" {
					return fmt.Errorf("unsafe thread resume parameters: %v", fields)
				}
				return nil
			},
		},
		{"thread/turns/list", map[string]any{"data": []turn{completedTurn(req)}}, nil},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := rt.Run(ctx, req, func(string, string) error {
		t.Error("active known turn needs no new checkpoint")
		return nil
	})
	verify()
	if err != nil || got.Text != "completed evidence" || got.TurnID != req.Task.TurnID {
		t.Fatalf("active persisted turn=%+v, err=%v", got, err)
	}
}

func TestRunDoesNotSendTurnIfThreadCheckpointFails(t *testing.T) {
	req := runRequest()
	rt, verify := scriptedRuntime(t, freshSteps(req, nil)[:3])
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	saveErr := errors.New("cannot persist thread")
	got, err := rt.Run(ctx, req, func(string, string) error { return saveErr })
	verify()
	if !errors.Is(err, saveErr) || got.ThreadID != "thread-1" || got.TurnID != "" {
		t.Fatalf("Run=%+v, err=%v, want saved thread and checkpoint error", got, err)
	}
}

func TestRunRejectsNonSubscriptionAccountBeforeThread(t *testing.T) {
	req := runRequest()
	for _, account := range []any{nil, map[string]string{"type": "apiKey"}} {
		rt, verify := scriptedRuntime(t, []fakeStep{
			{"config/read", map[string]any{"config": map[string]any{"model_provider": "openai"}}, nil},
			{"account/read", map[string]any{"account": account}, nil},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		got, err := rt.Run(ctx, req, func(string, string) error {
			t.Error("unexpected checkpoint for unsupported account")
			return nil
		})
		cancel()
		verify()
		if err == nil || got.ThreadID != "" {
			t.Fatalf("unsupported account admitted: result=%+v, err=%v", got, err)
		}
	}
}

func TestRunRejectsUnsafeInheritedConfigBeforeThread(t *testing.T) {
	req := runRequest()
	configs := []map[string]any{
		{"model_provider": "other"},
		{"model_provider": "openai", "openai_base_url": "https://api.openai.com/v1"},
		{"model_provider": "openai", "project_doc_max_bytes": 32768},
		{"model_provider": "openai", "features": map[string]bool{"shell_tool": true}},
		{"model_provider": "openai", "mcp_servers": map[string]any{"tool": map[string]any{}}},
	}
	for _, config := range configs {
		rt, verify := scriptedRuntime(t, []fakeStep{
			{"config/read", map[string]any{"config": config}, nil},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		got, err := rt.Run(ctx, req, func(string, string) error {
			t.Error("unexpected checkpoint with unsafe configuration")
			return nil
		})
		cancel()
		verify()
		if err == nil || got.ThreadID != "" {
			t.Fatalf("unsafe configuration admitted: result=%+v, err=%v", got, err)
		}
	}
}
