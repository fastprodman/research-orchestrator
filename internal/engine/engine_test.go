package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"research-orchestrator/internal/model"
	"research-orchestrator/internal/quota"
)

type memoryStore struct {
	ledger   quota.Ledger
	projects []*model.State
	mu       sync.Mutex
	saved    map[string][]byte
}

func (s *memoryStore) LoadLedger() (quota.Ledger, error) { return s.ledger, nil }
func (s *memoryStore) SaveLedger(l quota.Ledger) error   { s.ledger = l; return nil }
func (s *memoryStore) Policy() (quota.Policy, error)     { return quota.DefaultPolicy(), nil }

func (s *memoryStore) List() ([]*model.State, error) { return s.projects, nil }
func (s *memoryStore) WorkDir(id string) string      { return id }
func (s *memoryStore) Save(state *model.State) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.saved == nil {
		s.saved = make(map[string][]byte)
	}
	data, err := json.Marshal(state)
	s.saved[state.ID] = data
	return err
}

func (s *memoryStore) snapshot(id string) model.State {
	s.mu.Lock()
	defer s.mu.Unlock()
	var state model.State
	_ = json.Unmarshal(s.saved[id], &state)
	return state
}

type fakeRuntime struct {
	usage   model.Usage
	usageFn func() (model.Usage, error)
	run     func(context.Context, model.RunRequest, func(string, string) error) (model.RunResult, error)
}

func (f fakeRuntime) Usage(context.Context) (model.Usage, error) {
	if f.usageFn != nil {
		return f.usageFn()
	}
	return f.usage, nil
}
func (f fakeRuntime) Run(ctx context.Context, req model.RunRequest, checkpoint func(string, string) error) (model.RunResult, error) {
	return f.run(ctx, req, checkpoint)
}

var testReset = time.Now().Add(time.Hour)

func allowedUsage() model.Usage {
	return model.Usage{AccountID: "test", Allowed: true, Windows: []model.Window{{Name: "primary", DurationMinutes: 300, UsedPercent: 10, ResetsAt: testReset}, {Name: "weekly", DurationMinutes: 10080, UsedPercent: 1, ResetsAt: testReset}}}
}

func project(id string) *model.State {
	return &model.State{ID: id, Status: "ready", Config: model.Config{
		Objective: "Learn about cats", Methodology: "Use evidence", Planner: "planner", Reviewer: "reviewer",
		Roles:  map[string]model.Role{"planner": {Model: "fake"}, "reviewer": {Model: "fake"}, "researcher": {Model: "fake"}},
		Limits: model.Limits{MaxTasks: 10, MaxTurns: 10, MaxConcurrent: 2, MaxUsagePercent: 80, TaskTimeoutSeconds: 30},
	}}
}

func decisionText(decision model.Decision) string {
	data, _ := json.Marshal(decision)
	return string(data)
}

func researchText(outcome researchOutcome) string {
	data, _ := json.Marshal(outcome)
	return string(data)
}

func TestIterativeResearch(t *testing.T) {
	state := project("project")
	storage := &memoryStore{projects: []*model.State{state}}
	var mu sync.Mutex
	calls := map[string]int{}
	runtime := fakeRuntime{usage: allowedUsage(), run: func(ctx context.Context, req model.RunRequest, checkpoint func(string, string) error) (model.RunResult, error) {
		persisted := storage.snapshot(req.ProjectID)
		if task := findTask(&persisted, req.Task.ID); task == nil || task.Status != "running" || persisted.Turns == 0 {
			return model.RunResult{}, errors.New("launch intent was not persisted")
		}
		if err := checkpoint("thread-"+req.Task.ID, "turn-"+req.Task.ID); err != nil {
			return model.RunResult{}, err
		}
		persisted = storage.snapshot(req.ProjectID)
		if task := findTask(&persisted, req.Task.ID); task.TurnID == "" {
			return model.RunResult{}, errors.New("turn checkpoint was not persisted")
		}
		mu.Lock()
		calls[req.Task.Kind]++
		count := calls[req.Task.Kind]
		mu.Unlock()
		var result string
		switch req.Task.Kind {
		case "plan":
			result = decisionText(model.Decision{Action: "continue", Reason: "Research needed", Tasks: []model.Proposal{
				{ID: "a", Role: "researcher", Prompt: "Find sources"},
				{ID: "b", Role: "researcher", Prompt: "Compare them", DependsOn: []string{"a"}},
			}})
		case "research":
			if req.Task.ID == "b" && !strings.Contains(req.Prompt, "finding-a") {
				return model.RunResult{}, errors.New("dependent prompt missing evidence")
			}
			result = researchText(researchOutcome{Action: "findings", Findings: "finding-" + req.Task.ID})
		case "review":
			if !strings.Contains(req.Prompt, "finding-a") || !strings.Contains(req.Prompt, "finding-b") {
				return model.RunResult{}, errors.New("review missing prior evidence")
			}
			if count == 1 {
				result = decisionText(model.Decision{Action: "continue", Reason: "Gap remains", Tasks: []model.Proposal{{ID: "c", Role: "researcher", Prompt: "Resolve gap"}}})
			} else {
				result = decisionText(model.Decision{Action: "conclude", Reason: "Evidence gathered", Conclusion: "Final findings"})
			}
		}
		return model.RunResult{Text: result}, nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := Run(ctx, storage, runtime, Options{MaxConcurrent: 2, PollInterval: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if state.Status != "completed" || state.Conclusion != "Final findings" || state.Turns != 6 || len(state.Tasks) != 6 {
		t.Fatalf("unexpected final state: %+v", state)
	}
	for _, task := range state.Tasks {
		if task.Status != "done" || task.Attempts != 1 || task.TurnID == "" {
			t.Errorf("unexpected task: %+v", task)
		}
	}
}

func TestGlobalConcurrency(t *testing.T) {
	first, second := project("a"), project("b")
	storage := &memoryStore{projects: []*model.State{second, first}}
	started := make(chan string, 2)
	barrier := make(chan struct{})
	runtime := fakeRuntime{usage: allowedUsage(), run: func(ctx context.Context, req model.RunRequest, _ func(string, string) error) (model.RunResult, error) {
		started <- req.ProjectID
		select {
		case <-barrier:
		case <-ctx.Done():
			return model.RunResult{}, ctx.Err()
		}
		return model.RunResult{Text: decisionText(model.Decision{Action: "insufficient", Reason: "No evidence"})}, nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, storage, runtime, Options{MaxConcurrent: 2, PollInterval: time.Millisecond}) }()
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case id := <-started:
			seen[id] = true
		case <-ctx.Done():
			t.Fatal("projects did not launch concurrently")
		}
	}
	close(barrier)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if first.Status != "insufficient" || second.Status != "insufficient" {
		t.Fatal("both projects must advance")
	}
}

func TestQuotaPreventsLaunch(t *testing.T) {
	for _, test := range []struct {
		name  string
		usage model.Usage
	}{
		{"unknown", model.Usage{}},
		{"disallowed", model.Usage{Windows: allowedUsage().Windows}},
		{"threshold", model.Usage{Allowed: true, Windows: []model.Window{{Name: "weekly", UsedPercent: 80, ResetsAt: time.Now().Add(time.Hour)}}}},
		{"expired", model.Usage{Allowed: true, Windows: []model.Window{{Name: "weekly", ResetsAt: time.Now().Add(-time.Hour)}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			state := project("quota")
			runtime := fakeRuntime{usage: test.usage, run: func(context.Context, model.RunRequest, func(string, string) error) (model.RunResult, error) {
				panic("unexpected launch without quota")
			}}
			if err := Run(context.Background(), &memoryStore{projects: []*model.State{state}}, runtime, Options{MaxConcurrent: 1, Once: true}); err != nil {
				t.Fatal(err)
			}
			if state.Turns != 0 || state.Status != "running" || state.Reason == "" || state.Tasks[0].Status != "pending" {
				t.Fatalf("unexpected quota-wait state: %+v", state)
			}
		})
	}
}

func TestRecoverReservedTurnAtLimit(t *testing.T) {
	state := project("recovery")
	state.Status = "running"
	state.Config.Limits.MaxTurns = 1
	state.Turns = 1
	state.Tasks = []model.Task{{ID: "orchestrator-plan", Role: "planner", Kind: "plan", Status: "running", ThreadID: "existing-thread", TurnID: "existing-turn", Attempts: 1}}
	runtime := fakeRuntime{usage: model.Usage{}, run: func(_ context.Context, req model.RunRequest, _ func(string, string) error) (model.RunResult, error) {
		if req.Task.ThreadID != "existing-thread" || req.Task.TurnID != "existing-turn" {
			return model.RunResult{}, errors.New("missing persisted session")
		}
		return model.RunResult{Text: decisionText(model.Decision{Action: "insufficient", Reason: "Not enough evidence"})}, nil
	}}
	if err := Run(context.Background(), &memoryStore{projects: []*model.State{state}}, runtime, Options{MaxConcurrent: 1, Once: true}); err != nil {
		t.Fatal(err)
	}
	if state.Status != "insufficient" || state.Turns != 1 || state.Tasks[0].Attempts != 1 {
		t.Fatalf("unexpected recovery: %+v", state)
	}
}

func TestQuotaAutomaticallyResumes(t *testing.T) {
	state := project("quota-resume")
	checks := 0
	storage := &memoryStore{projects: []*model.State{state}}
	runtime := fakeRuntime{usageFn: func() (model.Usage, error) {
		checks++
		if checks == 1 {
			return model.Usage{}, errors.New("temporarily unavailable")
		}
		if stored := storage.snapshot(state.ID); stored.Reason == "" {
			return model.Usage{}, errors.New("quota wait was not persisted")
		}
		return allowedUsage(), nil
	}, run: func(context.Context, model.RunRequest, func(string, string) error) (model.RunResult, error) {
		return model.RunResult{Text: decisionText(model.Decision{Action: "insufficient", Reason: "No evidence"})}, nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := Run(ctx, storage, runtime, Options{MaxConcurrent: 1, PollInterval: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if checks < 2 || state.Status != "insufficient" || state.Turns != 1 {
		t.Fatalf("unexpected quota recovery: checks=%d state=%+v", checks, state)
	}
}

func TestCancellationPreservesCheckpointAndAttempt(t *testing.T) {
	state := project("cancel")
	storage := &memoryStore{projects: []*model.State{state}}
	ctx, cancel := context.WithCancel(context.Background())
	runtime := fakeRuntime{usage: allowedUsage(), run: func(ctx context.Context, req model.RunRequest, checkpoint func(string, string) error) (model.RunResult, error) {
		if err := checkpoint("thread", "turn"); err != nil {
			return model.RunResult{}, err
		}
		cancel()
		<-ctx.Done()
		return model.RunResult{}, ctx.Err()
	}}
	if err := Run(ctx, storage, runtime, Options{MaxConcurrent: 1, PollInterval: time.Millisecond}); !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected cancellation: %v", err)
	}
	if state.Turns != 1 || state.Tasks[0].Status != "running" || state.Tasks[0].TurnID != "turn" || state.Tasks[0].Attempts != 1 {
		t.Fatalf("checkpoint not preserved: %+v", state.Tasks[0])
	}
}

func TestInvalidProposalsDoNotMutateGraph(t *testing.T) {
	for _, test := range []struct {
		name      string
		proposals []model.Proposal
	}{
		{"duplicate", []model.Proposal{{ID: "a", Role: "researcher", Prompt: "First"}, {ID: "a", Role: "researcher", Prompt: "Second"}}},
		{"cycle", []model.Proposal{{ID: "a", Role: "researcher", Prompt: "A", DependsOn: []string{"b"}}, {ID: "b", Role: "researcher", Prompt: "B", DependsOn: []string{"a"}}}},
		{"missing", []model.Proposal{{ID: "a", Role: "researcher", Prompt: "A", DependsOn: []string{"missing"}}}},
		{"unsafe", []model.Proposal{{ID: "../other", Role: "researcher", Prompt: "A"}}},
		{"role", []model.Proposal{{ID: "a", Role: "unknown", Prompt: "A"}}},
		{"reserved", []model.Proposal{{ID: "orchestrator-review-1", Role: "researcher", Prompt: "A"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			state := project("test")
			state.Status = "running"
			state.Tasks = []model.Task{{ID: "orchestrator-plan", Kind: "plan", Role: "planner", Status: "running"}}
			finishTask(state, &state.Tasks[0], decisionText(model.Decision{Action: "continue", Reason: "Proposals", Tasks: test.proposals}))
			advance(state, 0)
			if state.Status != "blocked" || len(state.Tasks) != 1 || state.Tasks[0].Status != "blocked" {
				t.Fatalf("invalid proposal modified the task graph: %+v", state)
			}
		})
	}
}

func TestResearchInputBlocksOnlyDependentTasks(t *testing.T) {
	state := project("research-input")
	state.Status = "running"
	state.Config.Limits.MaxConcurrent = 1
	state.Tasks = []model.Task{
		{ID: "question", Kind: "research", Role: "researcher", Prompt: "Question", Status: "pending"},
		{ID: "dependent", Kind: "research", Role: "researcher", Prompt: "Dependent", Status: "pending", DependsOn: []string{"question"}},
		{ID: "independent", Kind: "research", Role: "researcher", Prompt: "Independent", Status: "pending"},
	}
	storage := &memoryStore{projects: []*model.State{state}}
	runtime := fakeRuntime{usage: allowedUsage(), run: func(_ context.Context, req model.RunRequest, _ func(string, string) error) (model.RunResult, error) {
		switch req.Task.ID {
		case "question":
			return model.RunResult{Text: researchText(researchOutcome{Action: "request_input", Reason: "Need operator help", Question: "Which source?"})}, nil
		case "independent":
			return model.RunResult{Text: researchText(researchOutcome{Action: "findings", Findings: "Independent evidence"})}, nil
		default:
			return model.RunResult{}, errors.New("blocked dependent must not launch")
		}
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := Run(ctx, storage, runtime, Options{MaxConcurrent: 2, PollInterval: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if state.Status != "blocked" || state.Tasks[0].Error != "Which source?" || state.Tasks[1].Status != "pending" || state.Tasks[2].Result != "Independent evidence" || state.Turns != 2 {
		t.Fatalf("unexpected blocked project state: %+v", state)
	}
}

func TestResearchArtifactsAndTypedRequest(t *testing.T) {
	state := project("artifacts")
	state.Status = "running"
	state.Tasks = []model.Task{{ID: "dataset", Role: "researcher", Kind: "research", Status: "running", Attempts: 1}}
	task := &state.Tasks[0]
	partial := researchText(researchOutcome{
		Action: "request_input", RequestKind: "credential", Reason: "Access needed", Question: "Configure source authentication externally and report completion.", Findings: "Partial research", Artifacts: []model.Artifact{
			{Name: "data", Format: "csv", Content: "subject,count\ncat,1\n", Attempt: 999},
		},
	})
	finishTask(state, task, partial)
	if task.Status != "blocked" || task.RequestKind != "credential" || len(task.Artifacts) != 1 || task.Artifacts[0].Attempt != 1 {
		t.Fatalf("partial artifact or request not accepted correctly: %+v", task)
	}
	task.PriorResult, task.Input, task.Attempts = task.Result, "Configured", 2
	request := makeRequest(state, *task, "work")
	for _, expected := range []string{"Partial research", "subject,count", "Configured", "Never request or include credential values"} {
		if !strings.Contains(request.Prompt, expected) {
			t.Errorf("resume prompt missing %q", expected)
		}
	}
	finishTask(state, task, researchText(researchOutcome{
		Action: "findings", RequestKind: "none", Findings: "Full evidence", Artifacts: []model.Artifact{
			{Name: "data", Format: "json", Content: `{"count":2}`},
			{Name: "report", Format: "md", Content: "# Evidence"},
		},
	}))
	if task.Status != "done" || task.RequestKind != "" || task.Result != "Full evidence" || len(task.Artifacts) != 3 || task.Artifacts[1].Attempt != 2 || task.Artifacts[2].Attempt != 2 {
		t.Fatalf("unexpected result or lost partial data: %+v", task)
	}
	dependent := model.Task{ID: "compare", Role: "researcher", Kind: "research", DependsOn: []string{"dataset"}}
	request = makeRequest(state, dependent, "work")
	for _, expected := range []string{"Full evidence", "# Evidence", "subject,count", `\"count\":2`} {
		if !strings.Contains(request.Prompt, expected) {
			t.Errorf("dependent prompt missing %q: %s", expected, request.Prompt)
		}
	}
}

func TestRejectInvalidResearchArtifacts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		artifacts []model.Artifact
	}{
		{"unsafe name", []model.Artifact{{Name: "../unsafe", Format: "md", Content: "text"}}},
		{"format", []model.Artifact{{Name: "file", Format: "exe", Content: "data"}}},
		{"json", []model.Artifact{{Name: "file", Format: "json", Content: "not json"}}},
		{"csv", []model.Artifact{{Name: "file", Format: "csv", Content: "x,y\n1\n"}}},
		{"empty", []model.Artifact{{Name: "file", Format: "md", Content: " "}}},
		{"duplicate", []model.Artifact{{Name: "file", Format: "md", Content: "a"}, {Name: "file", Format: "md", Content: "b"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := project("artifact-test")
			task := model.Task{Kind: "research", Status: "running", Attempts: 1}
			finishTask(state, &task, researchText(researchOutcome{Action: "findings", Findings: "Results", Artifacts: tc.artifacts}))
			if task.Status != "blocked" || len(task.Artifacts) != 0 || !strings.Contains(task.Error, "invalid research artifacts") {
				t.Fatalf("invalid artifacts accepted: %+v", task)
			}
		})
	}
}

func TestRequestKindValidation(t *testing.T) {
	for _, tc := range []struct {
		action   string
		category string
		want     string
		valid    bool
	}{
		{"request_input", "", "information", true},
		{"request_input", "information", "information", true},
		{"request_input", "decision", "decision", true},
		{"request_input", "credential", "credential", true},
		{"request_input", "permission", "permission", true},
		{"request_input", "none", "", false},
		{"request_input", "arbitrary", "", false},
		{"continue", "", "", true},
		{"findings", "none", "", true},
		{"conclude", "permission", "", false},
	} {
		t.Run(tc.action+"/"+tc.category, func(t *testing.T) {
			got, err := requestKind(tc.action, tc.category)
			if (err == nil) != tc.valid || got != tc.want {
				t.Fatalf("request kind %q, err=%v", got, err)
			}
		})
	}
	state := project("request")
	state.Status = "running"
	task := model.Task{Kind: "plan", Status: "running"}
	finishTask(state, &task, decisionText(model.Decision{Action: "request_input", Reason: "Approval needed", Question: "May research use this source?", RequestKind: "permission"}))
	if task.Status != "blocked" || task.RequestKind != "permission" {
		t.Fatalf("planner request kind missing: %+v", task)
	}
}

type fatalError struct{}

func (fatalError) Error() string { return "transport disconnected" }
func (fatalError) Fatal() bool   { return true }

func TestFatalRuntimeErrorStopsScheduler(t *testing.T) {
	first, second := project("first"), project("second")
	storage := &memoryStore{projects: []*model.State{first, second}}
	runtime := fakeRuntime{usage: allowedUsage(), run: func(_ context.Context, req model.RunRequest, checkpoint func(string, string) error) (model.RunResult, error) {
		if req.ProjectID != "first" {
			return model.RunResult{}, errors.New("scheduler launched after fatal error")
		}
		if err := checkpoint("thread", "turn"); err != nil {
			return model.RunResult{}, err
		}
		return model.RunResult{}, fatalError{}
	}}
	err := Run(context.Background(), storage, runtime, Options{MaxConcurrent: 1, PollInterval: time.Millisecond})
	var fatal fatalError
	if !errors.As(err, &fatal) {
		t.Fatalf("expected fatal error, got %v", err)
	}
	if first.Tasks[0].Status != "running" || first.Tasks[0].TurnID != "turn" || second.Turns != 0 {
		t.Fatalf("fatal recovery state: %+v / %+v", first, second)
	}
}

func TestFatalUsageErrorStopsScheduler(t *testing.T) {
	state := project("usage-fatal")
	runtime := fakeRuntime{usageFn: func() (model.Usage, error) {
		return model.Usage{}, fatalError{}
	}, run: func(context.Context, model.RunRequest, func(string, string) error) (model.RunResult, error) {
		panic("generation launched despite a fatal usage error")
	}}
	err := Run(context.Background(), &memoryStore{projects: []*model.State{state}}, runtime, Options{MaxConcurrent: 1, PollInterval: time.Millisecond})
	var fatal fatalError
	if !errors.As(err, &fatal) || state.Turns != 0 {
		t.Fatalf("expected fatal usage error without a turn, got %v / %+v", err, state)
	}
}

func TestHumanInputRequest(t *testing.T) {
	state := project("input")
	storage := &memoryStore{projects: []*model.State{state}}
	runtime := fakeRuntime{usage: allowedUsage(), run: func(_ context.Context, req model.RunRequest, _ func(string, string) error) (model.RunResult, error) {
		if req.Task.Input == "" {
			return model.RunResult{Text: decisionText(model.Decision{Action: "request_input", Reason: "Clarification", Question: "Which source?"})}, nil
		}
		if !strings.Contains(req.Prompt, "source A") {
			return model.RunResult{}, errors.New("user input missing")
		}
		return model.RunResult{Text: decisionText(model.Decision{Action: "insufficient", Reason: "Source unavailable"})}, nil
	}}
	options := Options{MaxConcurrent: 1, PollInterval: time.Millisecond}
	if err := Run(context.Background(), storage, runtime, options); err != nil {
		t.Fatal(err)
	}
	if state.Status != "blocked" || state.Tasks[0].Error != "Which source?" {
		t.Fatalf("unexpected blocked project: %+v", state)
	}
	task := &state.Tasks[0]
	task.Input, task.Status, task.ThreadID, task.TurnID = "source A", "pending", "", ""
	state.Status = "ready"
	if err := Run(context.Background(), storage, runtime, options); err != nil {
		t.Fatal(err)
	}
	if state.Status != "insufficient" || state.Turns != 2 {
		t.Fatalf("unexpected resumed project: %+v", state)
	}
}
