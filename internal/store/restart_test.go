package store

import (
	"research-orchestrator/internal/model"
	"testing"
)

func TestRestartPreservesCompletedTool(t *testing.T) {
	s := openTestStore(t)
	p := createProject(t, s, "retry-tool")
	p.Status = "blocked"
	p.Tasks = []model.Task{{ID: "acquire", Status: "blocked", Tool: &model.ToolCall{Source: "api"}, ToolDone: true, Attempts: 2, ThreadID: "old", Artifacts: []model.Artifact{{Name: "dataset", Format: "json", Content: "[1,2]", Attempt: 1}}}}
	if err := s.Save(p); err != nil {
		t.Fatal(err)
	}
	if err := s.QueueControl(p.ID, Control{Action: "restart", TaskID: "acquire"}); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.ApplyControls(p); !changed || err != nil {
		t.Fatalf("restart: %v", err)
	}
	task := p.Tasks[0]
	if !task.ToolDone || task.ThreadID != "" || task.Status != "pending" || len(task.Artifacts) != 1 || task.Artifacts[0].Content != "[1,2]" {
		t.Fatal("restart lost a completed acquisition")
	}
}
