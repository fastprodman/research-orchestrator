package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"research-orchestrator/internal/experiment"
	"research-orchestrator/internal/model"
)

type toolExecutor func(context.Context, model.Tools, model.ToolCall, *model.Artifact, string) ([]model.Artifact, error)

func requestResource(t *model.Task, kind, question string) {
	d := model.Decision{Action: "request_input", Question: question, RequestKind: kind, Reason: "Required by configured research source"}
	raw, _ := json.Marshal(d)
	t.Result, t.RequestKind = string(raw), kind
	blockTask(t, question)
}

// Only explicitly named artifacts on direct, completed dependencies can be read.
func resolveInput(p *model.State, t *model.Task) (*model.Artifact, error) {
	if t.Tool.Input == "" {
		return nil, nil
	}
	id, name, ok := strings.Cut(t.Tool.Input, "/")
	if ok {
		for _, dep := range t.DependsOn {
			if dep != id {
				continue
			}
			other := findTask(p, id)
			if other == nil || other.Status != "done" {
				break
			}
			for i := len(other.Artifacts) - 1; i >= 0; i-- {
				if other.Artifacts[i].Name == name {
					artifact := other.Artifacts[i]
					return &artifact, nil
				}
			}
		}
	}
	return nil, errors.New("requested input is not a completed dependency artifact")
}

func prepareTool(ctx context.Context, storage Storage, p *model.State, t *model.Task, opts Options, key jobKey, results chan<- jobResult) (bool, error) {
	tools, call := p.Config.Tools, *t.Tool
	if err := tools.ValidateCall(call); err != nil {
		blockTask(t, err.Error())
		return true, nil
	}
	src := tools.Sources[call.Source]
	if t.ToolGrant == "deny" {
		// Preserve the refusal and let the researcher explore another approach.
		t.ToolDone = true
		t.Status = "pending"
		t.Input += "\nConfigured source unavailable. Investigate alternatives without using that resource."
		return true, nil
	}
	if src.RequirePermission && t.ToolGrant != "allow" {
		requestResource(t, "permission", "Allow read access to configured source "+call.Source+" for this task?")
		return true, nil
	}
	input, err := resolveInput(p, t)
	if err != nil {
		blockTask(t, err.Error())
		return true, nil
	}
	execute := opts.executeTool
	if execute == nil {
		execute = experiment.ExecuteWithCredential
	}
	timeout := time.Duration(p.Config.Limits.TaskTimeoutSeconds) * time.Second
	t.Status = "preparing"
	t.Error = ""
	if err := storage.Save(p); err != nil {
		return false, err
	}
	go func() {
		jobCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		var secret string
		if src.CredentialEnv != "" && opts.ResolveCredential != nil {
			var err error
			secret, err = opts.ResolveCredential(key.project, call.Source, src)
			if err != nil {
				results <- jobResult{key: key, tool: true, err: errors.New("credential store unavailable")}
				return
			}
		}
		artifacts, err := execute(jobCtx, tools, call, input, secret)
		if err != nil && jobCtx.Err() != nil {
			err = jobCtx.Err()
		}
		results <- jobResult{key: key, tool: true, artifacts: artifacts, err: err}
	}()
	return false, nil
}

func finishTool(p *model.State, t *model.Task, r jobResult) {
	if r.err != nil {
		var missing *experiment.CredentialRequiredError
		switch {
		case errors.As(r.err, &missing):
			requestResource(t, "credential", "Provision credentials for "+missing.Source+" and report availability.")
		case errors.Is(r.err, context.Canceled):
			if t.Interruption == "" {
				t.Interruption = "controller stopped"
			}
		case errors.Is(r.err, context.DeadlineExceeded):
			t.Interruption = "tool timeout"
			t.Failures++
			if t.Failures >= 3 {
				blockTask(t, "repeated tool timeouts")
			}
		default:
			blockTask(t, "tool failed: "+r.err.Error())
		}
		return
	}
	for i := range r.artifacts {
		r.artifacts[i].Attempt = t.Attempts + 1
	}
	t.Attempts++
	// A tool checkpoint is an attempt, but consumes no generation budget.
	t.Artifacts = mergeArtifacts(t.Artifacts, r.artifacts)
	t.ToolDone = true
	t.Error = ""
}

func toolPrompt(c model.Config) string {
	if !c.Tools.Compute && len(c.Tools.Sources) == 0 {
		return ""
	}
	var names []string
	for id, src := range c.Tools.Sources {
		names = append(names, id+" ("+src.Format+")")
	}
	sort.Strings(names)
	return fmt.Sprintf("\nAllowed source IDs and formats: %v. Numerical interpreter enabled: %t. Set tool to null for ordinary tasks. Otherwise use source, input (task-id/artifact-name on a direct dependency), program; unused strings empty. %s\n", names, c.Tools.Compute, experiment.Instructions)
}

func clipped(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return fmt.Sprintf("%s… [truncated, %d bytes, SHA-256 %x]", strings.ToValidUTF8(s[:n], ""), len(s), sha256.Sum256([]byte(s)))
}

func preview(artifacts []model.Artifact, blind bool) []model.Artifact {
	var out []model.Artifact
	budget := 8192
	// Preserve compact quantitative outputs even when data previews are large.
	for _, priority := range []bool{true, false} {
		for _, a := range artifacts {
			isSummary := a.Name == "statistics" || a.Name == "manifest"
			if isSummary != priority || blind && a.Name != "dataset" && a.Name != "operator-file" {
				continue
			}
			if budget <= 0 {
				return out
			}
			a.Content = clipped(a.Content, min(2048, budget))
			budget -= len(a.Content) + len(a.Name)
			out = append(out, a)
		}
	}
	return out
}
