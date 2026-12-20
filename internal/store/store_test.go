package store

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"research-orchestrator/internal/model"
)

func validConfig() model.Config {
	return model.Config{
		Objective: "Study a topic",
		Roles: map[string]model.Role{
			"planner": {Model: "example-model", Effort: "medium"},
		},
		Planner: "planner", Reviewer: "planner",
		Limits: model.Limits{
			MaxTasks: 10, MaxTurns: 15, MaxConcurrent: 2,
			MaxUsagePercent: 70, TaskTimeoutSeconds: 60,
		},
	}
}

func openTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func createProject(t *testing.T, s *Store, id string) *model.State {
	t.Helper()
	if err := s.Create(id, validConfig()); err != nil {
		t.Fatal(err)
	}
	state, err := s.Read(id)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func TestCreateListAndReopen(t *testing.T) {
	s := openTestStore(t)
	states, err := s.List()
	if err != nil || len(states) != 0 {
		t.Fatalf("empty list: states=%v, err=%v", states, err)
	}
	first := createProject(t, s, "project-b")
	if first.Status != "ready" || len(first.Tasks) != 0 || first.Turns != 0 {
		t.Fatalf("unexpected initial state: %+v", first)
	}
	createProject(t, s, "project-a")
	if err := s.Create("project-b", validConfig()); err == nil {
		t.Fatal("duplicate project accepted")
	}
	reopened, err := Open(s.root)
	if err != nil {
		t.Fatal(err)
	}
	states, err = reopened.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 2 || states[0].ID != "project-a" || states[1].ID != "project-b" {
		t.Fatalf("unexpected listed projects: %+v", states)
	}
	if !reflect.DeepEqual(states[1], first) {
		t.Fatalf("reopened state differs: got %+v, want %+v", states[1], first)
	}
}

func TestListIgnoresInterruptedCreationStaging(t *testing.T) {
	s := openTestStore(t)
	createProject(t, s, "existing")
	staging := filepath.Join(s.root, "projects", ".create-interrupted")
	if err := os.Mkdir(staging, 0700); err != nil {
		t.Fatal(err)
	}
	states, err := s.List()
	if err != nil || len(states) != 1 || states[0].ID != "existing" {
		t.Fatalf("list after interrupted creation: states=%v, err=%v", states, err)
	}
	createProject(t, s, "new")
}

func TestUsageSnapshot(t *testing.T) {
	s := openTestStore(t)
	want := model.UsageRecord{CheckedAt: time.Now().Truncate(time.Second), Usage: model.Usage{Allowed: true,
		Windows: []model.Window{{Name: "codex/0", UsedPercent: 25, ResetsAt: time.Now().Add(time.Hour).Truncate(time.Second)}}}}
	if err := s.SaveUsage(want); err != nil {
		t.Fatal(err)
	}
	got, err := s.ReadUsage()
	if err != nil {
		t.Fatal(err)
	}
	if !got.CheckedAt.Equal(want.CheckedAt) || !got.Usage.Allowed || len(got.Usage.Windows) != 1 ||
		got.Usage.Windows[0].UsedPercent != 25 || !got.Usage.Windows[0].ResetsAt.Equal(want.Usage.Windows[0].ResetsAt) {
		t.Fatalf("unexpected quota snapshot: %+v", got)
	}
}

func TestExportSeparateDatasetArtifacts(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "datasets")
	state.Tasks = []model.Task{{ID: "research", Attempts: 2, Status: "done", Result: "Two datasets", Artifacts: []model.Artifact{
		{Name: "values", Format: "csv", Content: "a,b\n1,2", Attempt: 1},
		{Name: "values", Format: "json", Content: "[1,2]", Attempt: 2},
	}}}
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	for _, file := range []struct{ attempt, name, content string }{
		{"attempt-1", "values.csv", "a,b\n1,2"},
		{"attempt-2", "values.json", "[1,2]"},
	} {
		path := filepath.Join(s.WorkDir(state.ID), "datasets", "research", file.attempt, file.name)
		data, err := os.ReadFile(path)
		if err != nil || string(data) != file.content {
			t.Fatalf("read artifact %s: %q, %v", file.name, data, err)
		}
	}
	state.Tasks[0].Artifacts[0].Name = "../unsafe"
	if err := s.Save(state); err == nil {
		t.Fatal("invalid artifact was accepted")
	}
}

func TestCredentialRequestAcceptsStatusOnly(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "credential-test")
	state.Status, state.Reason = "paused", "paused by operator"
	question := "Configure the external service credential and report availability."
	result, err := json.Marshal(model.Decision{Action: "request_input", Question: question, RequestKind: "credential"})
	if err != nil {
		t.Fatal(err)
	}
	state.Tasks = []model.Task{{ID: "request", Status: "blocked", Error: question, Result: string(result), RequestKind: "credential"}}
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	if err := s.QueueControl(state.ID, Control{Action: "answer", TaskID: "request", Input: "arbitrary answer"}); err == nil {
		t.Fatal("credential request must reject free-form answers")
	}
	if err := s.QueueControl(state.ID, Control{Action: "credential", TaskID: "request", Input: "available"}); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.ApplyControls(state); !changed || err != nil {
		t.Fatalf("changed=%t err=%v", changed, err)
	}
	if state.Tasks[0].Status != "pending" || !strings.Contains(state.Tasks[0].Input, "External credential status: available") {
		t.Fatalf("unexpected resumed task: %+v", state.Tasks[0])
	}
	if state.Status != "paused" || state.Reason != "paused by operator" {
		t.Fatal("responding to a blocked task must preserve the project pause")
	}
}

func TestSaveHistoryAndArtifacts(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "research")
	state.Status = "completed"
	state.Conclusion = "A justified conclusion."
	state.Tasks = []model.Task{{
		ID: "task-1", Role: "planner", Kind: "research", Status: "done",
		Result: "Evidence with sources.", Input: "operator input",
		ThreadID: "thread-1", TurnID: "turn-1", Attempts: 1,
	}}
	state.Turns = 1
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	got, err := s.Read(state.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(state, got) {
		t.Fatalf("state did not round trip: got %+v, want %+v", got, state)
	}
	history, err := os.ReadDir(filepath.Join(s.projectDir(state.ID), "history"))
	if err != nil || len(history) == 0 {
		t.Fatalf("missing previous snapshot: history=%v, err=%v", history, err)
	}
	data, err := os.ReadFile(filepath.Join(s.projectDir(state.ID), "history", history[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var prior model.State
	if err := json.Unmarshal(data, &prior); err != nil {
		t.Fatal(err)
	}
	if prior.Status != "ready" || len(prior.Tasks) != 0 {
		t.Fatalf("wrong historical state: %+v", prior)
	}
	path := filepath.Join(s.WorkDir(state.ID), "task-1.json")
	data, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var artifact struct {
		Project string     `json:"project"`
		Task    model.Task `json:"task"`
	}
	if err := json.Unmarshal(data, &artifact); err != nil {
		t.Fatal(err)
	}
	want := state.Tasks[0]
	want.Input = ""
	if artifact.Project != state.ID || !reflect.DeepEqual(artifact.Task, want) {
		t.Fatalf("wrong exported artifact: %+v", artifact)
	}
	conclusion, err := os.ReadFile(filepath.Join(s.WorkDir(state.ID), "conclusion.md"))
	if err != nil || strings.TrimSpace(string(conclusion)) != state.Conclusion {
		t.Fatalf("conclusion=%q, err=%v", conclusion, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := s.Export(got); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("artifact not recreated: %v", err)
	}
}

func TestLockExcludesIndependentHandles(t *testing.T) {
	s := openTestStore(t)
	other, err := Open(s.root)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := s.Lock()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lock.Close() })
	second, err := other.Lock()
	if err == nil {
		second.Close()
		t.Fatal("two concurrent writer locks acquired")
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	second, err = other.Lock()
	if err != nil {
		t.Fatalf("lock not available after release: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPauseResumeAndConsumeControls(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "research")
	if err := s.QueueControl(state.ID, Control{Action: "pause"}); err != nil {
		t.Fatal(err)
	}
	before, err := s.Read(state.ID)
	if err != nil || before.Status != "ready" {
		t.Fatalf("queue changed live snapshot: %+v, err=%v", before, err)
	}
	if changed, err := s.ApplyControls(state); !changed || err != nil {
		t.Fatalf("apply pause: changed=%t, err=%v", changed, err)
	}
	paused, err := s.Read(state.ID)
	if err != nil || paused.Status != "paused" {
		t.Fatalf("pause was not persisted: %+v, err=%v", paused, err)
	}
	if changed, err := s.ApplyControls(state); changed || err != nil {
		t.Fatalf("consumed control re-applied: changed=%t, err=%v", changed, err)
	}
	if err := s.QueueControl(state.ID, Control{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.ApplyControls(state); !changed || err != nil {
		t.Fatalf("apply resume: changed=%t, err=%v", changed, err)
	}
	resumed, err := s.Read(state.ID)
	if err != nil || resumed.Status != "ready" || resumed.Reason != "" {
		t.Fatalf("resume was not persisted: %+v, err=%v", resumed, err)
	}
}

func TestAnswerAndRetryBlockedTask(t *testing.T) {
	tests := []struct {
		name        string
		taskResult  string
		control     Control
		wantChanged bool
		wantThread  string
		wantTurn    string
		wantInput   string
	}{
		{
			name: "answer question", taskResult: `{"action":"request_input","question":"Which dataset?"}`,
			control:     Control{Action: "answer", TaskID: "task-1", Input: "  sample data  "},
			wantChanged: true, wantInput: "Question: Which dataset?\nAnswer: sample data",
		},
		{
			name: "retry interrupted task", control: Control{Action: "retry", TaskID: "task-1"},
			wantChanged: true, wantThread: "thread-1", wantTurn: "turn-1",
		},
		{
			name: "retry cannot bypass question", taskResult: `{"action":"request_input","question":"Which dataset?"}`,
			control:    Control{Action: "retry", TaskID: "task-1"},
			wantThread: "thread-1", wantTurn: "turn-1",
		},
		{
			name: "answer cannot reset failed task", control: Control{Action: "answer", TaskID: "task-1", Input: "data"},
			wantThread: "thread-1", wantTurn: "turn-1",
		},
		{
			name: "empty answer rejected", taskResult: `{"action":"request_input","question":"Which dataset?"}`,
			control:    Control{Action: "answer", TaskID: "task-1", Input: "  "},
			wantThread: "thread-1", wantTurn: "turn-1",
		},
		{
			name: "unknown task", control: Control{Action: "retry", TaskID: "task-2"},
			wantThread: "thread-1", wantTurn: "turn-1",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := openTestStore(t)
			state := createProject(t, s, "research")
			state.Status, state.Reason = "blocked", "operator action needed"
			state.Tasks = []model.Task{{
				ID: "task-1", Role: "planner", Status: "blocked", Result: test.taskResult,
				Error: "operator action needed", ThreadID: "thread-1", TurnID: "turn-1",
			}}
			var decision model.Decision
			if json.Unmarshal([]byte(test.taskResult), &decision) == nil && decision.Question != "" {
				state.Tasks[0].Error = decision.Question
			}
			if err := s.Save(state); err != nil {
				t.Fatal(err)
			}
			err := s.QueueControl(state.ID, test.control)
			if (err == nil) != test.wantChanged {
				t.Fatalf("queue: want accepted=%t, err=%v", test.wantChanged, err)
			}
			changed, err := s.ApplyControls(state)
			if changed != test.wantChanged || err != nil {
				t.Fatalf("apply: changed=%t, want %t, err=%v", changed, test.wantChanged, err)
			}
			got, err := s.Read(state.ID)
			if err != nil {
				t.Fatal(err)
			}
			task := got.Tasks[0]
			if task.ThreadID != test.wantThread || task.TurnID != test.wantTurn || task.Input != test.wantInput {
				t.Fatalf("wrong task state: %+v", task)
			}
			if changed && (got.Status != "ready" || task.Status != "pending" || task.Error != "" || got.Reason != "") {
				t.Fatalf("blocked project was not resumed: %+v", got)
			}
			if changed && test.control.Action == "answer" && task.Result != "" {
				t.Errorf("answer left obsolete decision in current task: %q", task.Result)
			}
			if !changed && (got.Status != "blocked" || task.Status != "blocked") {
				t.Fatalf("unrelated control affected blocked project: %+v", got)
			}
		})
	}
}

func TestSuccessiveHumanAnswersAreRetained(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "research")
	for i, question := range []string{"Which dataset?", "Which year?"} {
		state.Status = "blocked"
		task := model.Task{ID: "task-1", Role: "planner", Kind: "plan", Status: "blocked", Error: question}
		if i > 0 {
			task.Input = state.Tasks[0].Input
		}
		result, err := json.Marshal(model.Decision{Action: "request_input", Question: question})
		if err != nil {
			t.Fatal(err)
		}
		task.Result = string(result)
		state.Tasks = []model.Task{task}
		if err := s.Save(state); err != nil {
			t.Fatal(err)
		}
		if err := s.QueueControl(state.ID, Control{Action: "answer", TaskID: task.ID, Input: "sample"}); err != nil {
			t.Fatal(err)
		}
		if changed, err := s.ApplyControls(state); !changed || err != nil {
			t.Fatalf("changed=%t, err=%v", changed, err)
		}
	}
	got, err := s.Read(state.ID)
	if err != nil {
		t.Fatal(err)
	}
	want := "Question: Which dataset?\nAnswer: sample\n\nQuestion: Which year?\nAnswer: sample"
	if got.Tasks[0].Input != want {
		t.Errorf("answer history=%q, want %q", got.Tasks[0].Input, want)
	}
}

func TestRejectUnsafeProjectID(t *testing.T) {
	s := openTestStore(t)
	for _, id := range []string{"../outside", `..\outside`, "con", "project/other", "a:b"} {
		t.Run(id, func(t *testing.T) {
			if err := s.Create(id, validConfig()); err == nil {
				t.Error("Create accepted unsafe ID")
			}
			if _, err := s.Read(id); err == nil {
				t.Error("Read accepted unsafe ID")
			}
			if err := s.QueueControl(id, Control{Action: "pause"}); err == nil {
				t.Error("QueueControl accepted unsafe ID")
			}
			if err := s.Save(&model.State{ID: id}); err == nil {
				t.Error("Save accepted unsafe ID")
			}
		})
	}
}

func TestRejectUnsafeTaskArtifactPath(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "research")
	state.Tasks = []model.Task{{ID: "../outside", Result: "do not export"}}
	if err := s.Export(state); err == nil {
		t.Fatal("Export accepted unsafe task ID")
	}
	if err := s.Save(state); err == nil {
		t.Fatal("Save accepted unsafe task ID")
	}
	got, err := s.Read(state.ID)
	if err != nil || len(got.Tasks) != 0 {
		t.Fatalf("rejected save poisoned snapshot: %+v, err=%v", got, err)
	}
	path := filepath.Join(s.projectDir(state.ID), "outside.json")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("unexpected file outside artifact directory: %v", err)
	}
}
