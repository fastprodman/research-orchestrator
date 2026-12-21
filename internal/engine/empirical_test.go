package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"research-orchestrator/internal/experiment"
	"research-orchestrator/internal/model"
	"research-orchestrator/internal/store"
)

// This exercise uses the real store, controls and numerical interpreter. Only
// the provider, quota events, and (by default) external dataset are simulated.
func TestEmpiricalRecovery(t *testing.T) {
	root := t.TempDir()
	if evidenceRoot := os.Getenv("RESEARCH_EVIDENCE_ROOT"); evidenceRoot != "" {
		root = evidenceRoot
	}
	disk, err := store.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	cfg := project("exercise").Config
	cfg.Objective = "Estimate a sample mean and independently replicate it."
	cfg.Roles["verifier"] = model.Role{Model: "fake"}
	cfg.Quality = model.Quality{Hypotheses: map[string]string{"mean": "Sample mean exceeds five"}, VerifierRole: "verifier"}
	cfg.Limits.MaxTasks = 16
	cfg.Limits.MaxTurns = 18
	cfg.Tools = model.Tools{Compute: true, Sources: map[string]model.Source{"sample": {URL: "https://raw.githubusercontent.com/mwaskom/seaborn-data/master/iris.csv", Format: "csv", RequirePermission: true}}}
	cfg.Quality.RequireExperiment = true
	if err = disk.Create("exercise", cfg); err != nil {
		t.Fatal(err)
	}
	live := os.Getenv("RESEARCH_LIVE_DATA") == "1"
	options := Options{MaxConcurrent: 1, PollInterval: 20 * time.Millisecond}
	var acquisitions atomic.Int32
	options.executeTool = func(ctx context.Context, tools model.Tools, c model.ToolCall, input *model.Artifact, secret string) ([]model.Artifact, error) {
		if c.Source != "" {
			acquisitions.Add(1)
			if !live {
				return []model.Artifact{{Name: "dataset", Format: "csv", Content: "sepal_length\n4\n6\n8\n"}}, nil
			}
		}
		return experiment.ExecuteWithCredential(ctx, tools, c, input, secret)
	}
	var interrupted, exceeded atomic.Bool
	var attempts atomic.Int32
	var first, second float64
	usage := func() (model.Usage, error) {
		u := allowedUsage()
		if exceeded.Load() {
			u.Windows[0].UsedPercent = 93
		}
		return u, nil
	}
	run := func(ctx context.Context, r model.RunRequest, checkpoint func(string, string) error) (model.RunResult, error) {
		if err := checkpoint("session-"+r.Task.ID, fmt.Sprint(r.Task.Attempts)); err != nil {
			return model.RunResult{}, err
		}
		decision := func(d model.Decision) (model.RunResult, error) { return model.RunResult{Text: decisionText(d)}, nil }
		proposal := func(p model.Proposal) (model.RunResult, error) {
			return decision(model.Decision{Action: "continue", Reason: "Close the remaining evidence gap", Tasks: []model.Proposal{p}})
		}
		switch r.Task.Kind {
		case "plan":
			return proposal(model.Proposal{ID: "acquire", Role: "researcher", Prompt: "Obtain the sample", Tool: &model.ToolCall{Source: "sample"}})
		case "review":
			if strings.Contains(r.Prompt, "Blocked research tasks") {
				return decision(model.Decision{Action: "wait", Reason: "Need source permission"})
			}
			if !strings.Contains(r.Prompt, "measured mean") {
				return proposal(model.Proposal{ID: "estimate", Role: "researcher", Prompt: "Calculate the arithmetic sample mean", DependsOn: []string{"acquire"}, Tool: &model.ToolCall{Input: "acquire/dataset", Program: `{"aggregate":{"avg":{"op":"mean","expr":"sepal_length"}}}`}})
			}
			if !strings.Contains(r.Prompt, "independent replication") {
				return proposal(model.Proposal{ID: "verify", Role: "verifier", Prompt: "Replicate from original observations", DependsOn: []string{"acquire", "estimate"}, Tool: &model.ToolCall{Input: "acquire/dataset", Program: `{"aggregate":{"total":{"op":"sum","expr":"sepal_length"},"n":{"op":"count"}}}`}})
			}
			if math.Abs(first-second) > 1e-10 || second <= 5 {
				return model.RunResult{}, fmt.Errorf("independent result disagreed: %g vs %g", first, second)
			}
			return decision(model.Decision{Action: "conclude", Reason: "Independent sum/count agrees with the direct sample mean", Conclusion: fmt.Sprintf("Mean %.9f exceeds five for this sample only.", first), Assessments: []model.HypothesisAssessment{{Hypothesis: "mean", Outcome: "supported", Reason: "Agreement to 1e-10", Evidence: []string{"estimate"}, Verification: []string{"verify"}}}})
		}
		finding := "Sample acquired"
		if r.Task.ID == "estimate" && attempts.Add(1) == 1 {
			exceeded.Store(true)
			<-ctx.Done()
			interrupted.Store(true)
			return model.RunResult{}, model.InterruptedError{Cause: "quota"}
		}
		stats := map[string]float64{}
		for _, a := range r.Task.Artifacts {
			if a.Name == "statistics" {
				if err := json.Unmarshal([]byte(a.Content), &stats); err != nil {
					return model.RunResult{}, err
				}
			}
		}
		if r.Task.ID == "estimate" {
			first = stats["avg"]
			finding = fmt.Sprintf("measured mean %g", first)
		}
		if r.Task.ID == "verify" {
			if strings.Contains(r.Prompt, "measured mean") {
				return model.RunResult{}, fmt.Errorf("verification was not independent")
			}
			second = stats["total"] / stats["n"]
			if stats["n"] <= 0 || math.IsNaN(second) {
				return model.RunResult{}, fmt.Errorf("missing data")
			}
			finding = fmt.Sprintf("independent replication %g on %.0f rows", second, stats["n"])
		}
		return model.RunResult{Text: researchText(researchOutcome{Action: "findings", Findings: finding})}, nil
	}
	runtime := fakeRuntime{usageFn: usage, run: run}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err := Run(ctx, disk, runtime, options); err != nil {
		t.Fatal(err)
	}
	p, err := disk.Read("exercise")
	if err != nil {
		t.Fatal(err)
	}
	if p.Status != "blocked" || findTask(p, "acquire").RequestKind != "permission" || acquisitions.Load() != 0 {
		t.Fatalf("permission boundary: %+v", p)
	}
	if err := disk.QueueControl(p.ID, store.Control{Action: "permission", TaskID: "acquire", Input: "allow"}); err != nil {
		t.Fatal(err)
	}
	// Stop the controller after the interrupted turn is durably checkpointed.
	part, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- Run(part, disk, runtime, options) }()
	for {
		select {
		case err := <-done:
			p, _ := disk.Read("exercise")
			t.Fatalf("ended before interruption: %v %+v", err, p.Tasks)
		case <-time.After(15 * time.Millisecond):
			if !interrupted.Load() {
				continue
			}
			p, err = disk.Read("exercise")
			if err != nil {
				t.Fatal(err)
			}
			task := findTask(p, "estimate")
			if task != nil && task.Status == "pending" && task.ToolDone && task.Interruption != "" {
				stop()
				<-done
				goto restart
			}
		}
	}
restart:
	disk, err = store.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	exceeded.Store(false)
	if err := Run(ctx, disk, runtime, options); err != nil {
		t.Fatal(err)
	}
	p, err = disk.Read("exercise")
	if err != nil {
		t.Fatal(err)
	}
	if p.Status != "completed" || acquisitions.Load() != 1 || attempts.Load() != 2 {
		t.Fatalf("unexpected recovery %s: %+v", p.Status, p.Tasks)
	}
	t.Logf("live acquisition=%t, one permission, one active quota interruption, restart, %d turns: %s", live, p.Turns, p.Conclusion)
}
