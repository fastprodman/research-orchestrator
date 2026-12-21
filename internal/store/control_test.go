package store

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"research-orchestrator/internal/model"
)

func blockedRequest(t *testing.T, kind, question string, attempt int) model.Task {
	t.Helper()
	result, err := json.Marshal(model.Decision{Action: "request_input", Question: question, RequestKind: kind})
	if err != nil {
		t.Fatal(err)
	}
	return model.Task{ID: "request", Status: "blocked", Error: question, Result: string(result), RequestKind: kind, Attempts: attempt}
}

func TestFileControlValidatesAndPersistsOperatorArtifact(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "files")
	state.Status, state.Reason = "paused", "paused by operator"
	state.Tasks = []model.Task{blockedRequest(t, "file", "Supply the dataset.", 0)}
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []Control{
		{Action: "answer", TaskID: "request", Input: "untyped answer"},
		{Action: "file", TaskID: "request", Format: "json", Input: "not JSON"},
		{Action: "file", TaskID: "request", Format: "../txt", Input: "data"},
		{Action: "file", TaskID: "request", Format: "md", Input: "\xff"},
	} {
		if err := s.QueueControl(state.ID, invalid); err == nil {
			t.Errorf("invalid file control accepted: %s/%s", invalid.Action, invalid.Format)
		}
	}
	content := "name,value\nalpha,1\nbeta,2"
	control := Control{Action: "file", TaskID: "request", Format: "csv", Input: content}
	if err := s.QueueControl(state.ID, control); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.ApplyControls(state); !changed || err != nil {
		t.Fatalf("changed=%t err=%v", changed, err)
	}
	task := &state.Tasks[0]
	if state.Status != "paused" || task.Status != "pending" || len(task.Artifacts) != 1 {
		t.Fatalf("file answer did not resume only the task: %+v", state)
	}
	if artifact := task.Artifacts[0]; artifact.Name != operatorFileName || artifact.Attempt != 0 || artifact.Content != content {
		t.Fatalf("wrong file artifact: %+v", artifact)
	}
	if strings.Contains(task.Input, content) || !strings.Contains(task.Input, "operator-file.csv") {
		t.Fatalf("file answer should record provenance, not duplicate contents: %q", task.Input)
	}
	// A later agent turn or its retry may advance the task attempt, but the
	// originally supplied operator file must still point at attempt zero.
	task.Attempts, task.Status, task.Error = 1, "blocked", "runtime error"
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	if err := s.QueueControl(state.ID, Control{Action: "restart", TaskID: task.ID}); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.ApplyControls(state); !changed || err != nil {
		t.Fatalf("restart changed=%t err=%v", changed, err)
	}
	got, err := s.Read(state.ID)
	if err != nil || len(got.Tasks[0].Artifacts) != 1 || got.Tasks[0].Artifacts[0].Content != content {
		t.Fatalf("file input lost on restart: %v", err)
	}
	path := filepath.Join(s.WorkDir(state.ID), "datasets", task.ID, "attempt-0", "operator-file.csv")
	data, err := os.ReadFile(path)
	if err != nil || string(data) != content {
		t.Fatalf("operator dataset export changed: %q, err=%v", data, err)
	}
}

func TestQueuedResponseCannotAnswerLaterAttempt(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "replay")
	state.Tasks = []model.Task{blockedRequest(t, "information", "Which dataset?", 1)}
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	if err := s.QueueControl(state.ID, Control{Action: "answer", TaskID: "request", Input: "old answer"}); err != nil {
		t.Fatal(err)
	}
	state.Tasks = []model.Task{blockedRequest(t, "information", "Which dataset?", 2)}
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.ApplyControls(state); changed || err != nil {
		t.Fatalf("stale response changed new blocker: changed=%t err=%v", changed, err)
	}
	if state.Tasks[0].Status != "blocked" || state.Tasks[0].Input != "" {
		t.Fatal("stale response was applied")
	}
}

func TestQueuedResponseCannotAnswerChangedQuestionInSameAttempt(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "changed")
	state.Tasks = []model.Task{blockedRequest(t, "file", "First dataset", 0)}
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	if err := s.QueueControl(state.ID, Control{Action: "file", TaskID: "request", Format: "json", Input: "[1]"}); err != nil {
		t.Fatal(err)
	}
	state.Tasks = []model.Task{blockedRequest(t, "file", "Second dataset", 0)}
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.ApplyControls(state); changed || err != nil {
		t.Fatalf("stale response changed question: changed=%t err=%v", changed, err)
	}
}

func TestToolControlSetsActualSourceGrant(t *testing.T) {
	for _, test := range []struct {
		kind, input, want string
	}{
		{"permission", "allow", "allow"},
		{"permission", "deny", "deny"},
		{"credential", "available", ""},
		{"credential", "unavailable", "deny"},
	} {
		t.Run(test.kind+"/"+test.input, func(t *testing.T) {
			s := openTestStore(t)
			state := createProject(t, s, "grant")
			task := blockedRequest(t, test.kind, "May the source be used?", 0)
			task.Tool = &model.ToolCall{Source: "example"}
			state.Tasks = []model.Task{task}
			if err := s.Save(state); err != nil {
				t.Fatal(err)
			}
			if err := s.QueueControl(state.ID, Control{Action: test.kind, TaskID: task.ID, Input: test.input}); err != nil {
				t.Fatal(err)
			}
			if changed, err := s.ApplyControls(state); !changed || err != nil {
				t.Fatalf("changed=%t err=%v", changed, err)
			}
			if state.Tasks[0].ToolGrant != test.want {
				t.Errorf("grant=%q, want %q", state.Tasks[0].ToolGrant, test.want)
			}
		})
	}
}
