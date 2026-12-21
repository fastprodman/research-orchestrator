package engine

import (
	"strings"
	"testing"

	"research-orchestrator/internal/model"
)

func qualityProject() *model.State {
	return &model.State{
		ID: "quality", Status: "running",
		Config: model.Config{
			Quality: model.Quality{Hypotheses: map[string]string{"h1": "Test H1"}, VerifierRole: "verifier"},
			Roles: map[string]model.Role{
				"planner": {Model: "fake"}, "reviewer": {Model: "fake"}, "researcher": {Model: "fake"}, "verifier": {Model: "fake"},
			},
			Planner: "planner", Reviewer: "reviewer",
			Limits:    model.Limits{MaxTasks: 20, MaxTurns: 20, MaxConcurrent: 2, MaxUsagePercent: 70, TaskTimeoutSeconds: 30},
			Objective: "Test a hypothesis", Tools: model.Tools{Compute: true},
		},
		Tasks: []model.Task{
			{ID: "evidence", Kind: "research", Role: "researcher", Status: "done", Prompt: "Gather data", Result: "Observation 1"},
			{ID: "verification", Kind: "research", Role: "verifier", Status: "done", Prompt: "Replicate", DependsOn: []string{"evidence"}, Result: "Independent observation"},
			{ID: "review", Kind: "review", Role: "reviewer", Status: "running"},
		},
	}
}

func TestQualityRequiresIndependentEvidenceForBothOutcomes(t *testing.T) {
	for _, outcome := range []string{"supported", "refuted"} {
		t.Run(outcome, func(t *testing.T) {
			state := qualityProject()
			decision := model.Decision{Action: "conclude", Reason: "Independent replication", Conclusion: "Conclusion", Assessments: []model.HypothesisAssessment{{
				Hypothesis: "h1", Outcome: outcome, Reason: "Evidence and independent replication",
				Evidence: []string{"evidence"}, Verification: []string{"verification"},
			}}}
			current := findTask(state, "review")
			if err := validateDecision(state, current, decision); err != nil {
				t.Fatal(err)
			}
			decision.Assessments[0].Verification = []string{"evidence"}
			if err := validateDecision(state, current, decision); err == nil {
				t.Fatal("accepted self-verification")
			}
			decision.Assessments[0].Verification = []string{"verification"}
			findTask(state, "verification").DependsOn = nil
			if err := validateDecision(state, current, decision); err == nil {
				t.Fatal("accepted unrelated verification")
			}
		})
	}
}

func TestQualityInsufficientRequiresAttemptAndGaps(t *testing.T) {
	state := qualityProject()
	current := findTask(state, "review")
	decision := model.Decision{Action: "insufficient", Reason: "Missing measurements", Assessments: []model.HypothesisAssessment{{
		Hypothesis: "h1", Outcome: "inconclusive", Reason: "Data cannot settle H1", Evidence: []string{"evidence"},
	}}}
	if err := validateDecision(state, current, decision); err == nil {
		t.Fatal("accepted empty gaps")
	}
	decision.Gaps = []string{"Need another observation from a source unavailable to us"}
	if err := validateDecision(state, current, decision); err != nil {
		t.Fatal(err)
	}
	decision.Assessments[0].Evidence = nil
	state.Tasks[0].Status, state.Tasks[1].Status = "pending", "pending"
	if err := validateDecision(state, current, decision); err == nil {
		t.Fatal("accepted insufficient without research attempt")
	}
}

func TestQualityDuplicateAndStagnation(t *testing.T) {
	state := qualityProject()
	current := findTask(state, "review")
	proposal := model.Proposal{ID: "repeat", Role: "researcher", Prompt: "   gather   DATA "}
	if err := validateProposals(state, current, []model.Proposal{proposal}); err == nil {
		t.Fatal("accepted a task with the same normalized prompt and dependencies")
	}
	proposal.DependsOn = []string{"evidence"}
	if err := validateProposals(state, current, []model.Proposal{proposal}); err != nil {
		t.Fatal(err)
	}
	state.Config.Quality.MaxStagnantRounds = 1
	current.Status = "done"
	state.Tasks = append(state.Tasks,
		model.Task{ID: "repeat", Kind: "research", Role: "researcher", Status: "done", Prompt: "Additional test", Result: " OBSERVATION 1  "},
		model.Task{ID: "review2", Kind: "review", Status: "running", Role: "reviewer"})
	if got := stagnantRounds(state, "review2"); got != 1 {
		t.Fatalf("stagnant waves = %d, want 1", got)
	}
	proposal.ID = "new"
	if err := validateDecision(state, findTask(state, "review2"), model.Decision{Action: "continue", Reason: "Continue", Tasks: []model.Proposal{proposal}}); err == nil || !strings.Contains(err.Error(), "stagnation") {
		t.Fatalf("wanted stagnation rejection, got %v", err)
	}
}

func TestQualityAlternativesRewirePendingConsumer(t *testing.T) {
	state := qualityProject()
	state.Tasks[0].Status = "blocked"
	state.Tasks[1] = model.Task{ID: "compute", Kind: "research", Role: "researcher", Status: "pending", DependsOn: []string{"evidence"}, Tool: &model.ToolCall{Input: "evidence/dataset", Program: "count"}}
	current := findTask(state, "review")
	decision := model.Decision{Action: "continue", Reason: "Alternative source", Tasks: []model.Proposal{{
		ID: "alternative", Role: "researcher", Prompt: "Gather data elsewhere", Alternative: "evidence",
	}}}
	finishTask(state, current, decisionText(decision))
	if got := findTask(state, "evidence").Status; got != "superseded" {
		t.Fatalf("blocked task status = %s", got)
	}
	consumer := findTask(state, "compute")
	if consumer.DependsOn[0] != "alternative" || consumer.Tool.Input != "alternative/dataset" {
		t.Fatalf("consumer not rewired: %+v", consumer)
	}
	if task := findTask(state, "alternative"); task == nil || task.Alternative != "evidence" {
		t.Fatalf("replacement missing: %+v", task)
	}
}

func TestQualityToolDependenciesAndArtifactProtection(t *testing.T) {
	state := qualityProject()
	state.Tasks[0].Artifacts = []model.Artifact{{Name: "dataset", Format: "csv", Content: "x\n1\n"}}
	current := findTask(state, "review")
	proposal := model.Proposal{ID: "compute", Role: "researcher", Prompt: "Calculate", Tool: &model.ToolCall{Input: "evidence/dataset", Program: "count"}}
	if err := validateProposals(state, current, []model.Proposal{proposal}); err == nil {
		t.Fatal("accepted tool dependency omitted from DAG")
	}
	proposal.DependsOn = []string{"evidence"}
	if err := validateProposals(state, current, []model.Proposal{proposal}); err != nil {
		t.Fatal(err)
	}
	proposal.Tool.Input = "evidence/unknown"
	if err := validateProposals(state, current, []model.Proposal{proposal}); err == nil {
		t.Fatal("accepted nonexistent artifact")
	}
	task := &model.Task{ID: "compute", Kind: "research", Status: "running", Tool: &model.ToolCall{Program: "count"}, Artifacts: []model.Artifact{{Name: "computed", Format: "json", Content: "1"}}}
	finishTask(state, task, researchText(researchOutcome{Action: "findings", Findings: "Calculation", Artifacts: []model.Artifact{{Name: "computed", Format: "json", Content: "2"}}}))
	if task.Status != "blocked" || task.Artifacts[0].Content != "1" {
		t.Fatalf("agent could overwrite tool artifact: %+v", task)
	}
}

func TestQualityConfiguration(t *testing.T) {
	state := qualityProject()
	if err := state.Config.Validate(); err != nil {
		t.Fatal(err)
	}
	state.Config.Quality.VerifierRole = "reviewer"
	if err := state.Config.Validate(); err == nil {
		t.Fatal("accepted reviewer as independent verifier")
	}
}
