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
	"research-orchestrator/internal/pythonexec"
)

type toolExecutor func(context.Context, model.Tools, model.ToolCall, *model.Artifact, string) ([]model.Artifact, error)

func requestResource(t *model.Task, kind, question string) {
	d := model.Decision{Action: "request_input", Question: question, RequestKind: kind, Reason: "Required by configured research source"}
	raw, _ := json.Marshal(d)
	t.Result, t.RequestKind = string(raw), kind
	blockTask(t, question)
}

// Only explicitly named artifacts on direct, completed dependencies can be read.
func resolveInput(p *model.State, t *model.Task, selector string) (*model.Artifact, error) {
	if selector == "" {
		return nil, nil
	}
	id, name, ok := strings.Cut(selector, "/")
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

func prepareTool(ctx context.Context, storage Storage, p *model.State, t *model.Task, opts Options, key jobKey, checkpoints chan<- checkpoint, results chan<- jobResult) (bool, error) {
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
	if t.ToolAttempt == 0 {
		t.Attempts++
		t.ToolAttempt = t.Attempts
	}
	input, err := resolveInput(p, t, call.Input)
	if err != nil {
		blockTask(t, err.Error())
		return true, nil
	}
	inputs := map[string]model.Artifact{}
	for _, selector := range call.Inputs {
		id, name, _ := strings.Cut(selector, "/")
		if id == "collection" {
			artifact, err := pinCollection(p, t, name, opts)
			if err != nil {
				t.CollectionWaiting = name
				requestResource(t, "information", "Scheduled collection "+name+" is unavailable. Start collection or provide its configured data source.")
				return true, nil
			}
			inputs[selector] = artifact
			continue
		}
		artifact, err := resolveInput(p, t, selector)
		if err != nil {
			blockTask(t, err.Error())
			return true, nil
		}
		inputs[selector] = *artifact
	}
	execute := opts.executeTool
	timeout := time.Duration(p.Config.Limits.TaskTimeoutSeconds) * time.Second
	t.Status = "preparing"
	t.Error = ""
	prior := make([]model.Artifact, 0, len(t.Artifacts))
	for _, a := range t.Artifacts {
		if a.Attempt == t.ToolAttempt {
			prior = append(prior, a)
		}
	}
	workDir := storage.WorkDir(p.ID)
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
		var artifacts []model.Artifact
		var err error
		switch {
		case call.Python != "":
			artifacts, err = pythonexec.Execute(jobCtx, *tools.Python, call.Python, inputs, key.project+"/"+key.task, workDir)
		case execute != nil:
			artifacts, err = execute(jobCtx, tools, call, input, secret)
		default:
			artifacts, err = experiment.ExecuteWithCheckpoint(jobCtx, tools, call, input, secret, prior, func(delta []model.Artifact) error {
				ack := make(chan error, 1)
				checkpoints <- checkpoint{key: key, ack: ack, artifacts: delta}
				return <-ack
			})
		}
		if err != nil && jobCtx.Err() != nil {
			err = jobCtx.Err()
		}
		results <- jobResult{key: key, tool: true, artifacts: artifacts, err: err}
	}()
	return false, nil
}

func pinCollection(p *model.State, t *model.Task, source string, opts Options) (model.Artifact, error) {
	name := fmt.Sprintf("snapshot-%x", sha256.Sum256([]byte(source)))[:41]
	for _, artifact := range t.Artifacts {
		if artifact.Name == name {
			return artifact, nil
		}
	}
	if opts.ResolveCollection == nil {
		return model.Artifact{}, errors.New("collection resolver unavailable")
	}
	artifact, err := opts.ResolveCollection(p.ID, source)
	if err != nil {
		return model.Artifact{}, err
	}
	artifact.Name = name
	artifact.Attempt = t.Attempts + 1
	if t.ToolAttempt > 0 {
		artifact.Attempt = t.ToolAttempt
	}
	t.Artifacts = mergeArtifacts(t.Artifacts, []model.Artifact{artifact})
	return artifact, nil
}

func resumeCollection(p *model.State, opts Options) bool {
	if opts.ResolveCollection == nil || (p.Status != "running" && p.Status != "ready" && p.Status != "blocked") {
		return false
	}
	changed := false
	for i := range p.Tasks {
		t := &p.Tasks[i]
		if t.Status != "blocked" || t.CollectionWaiting == "" {
			continue
		}
		if _, err := opts.ResolveCollection(p.ID, t.CollectionWaiting); err != nil {
			continue
		}
		t.CollectionWaiting, t.RequestKind, t.Error, t.Result = "", "", "", ""
		t.Status = "pending"
		t.BlockedReview = false
		if p.Status == "blocked" {
			p.Status = "ready"
			p.Reason = ""
		}
		changed = true
	}
	return changed
}

func finishTool(p *model.State, t *model.Task, r jobResult) {
	if len(r.artifacts) > 0 {
		for i := range r.artifacts {
			r.artifacts[i].Attempt = t.ToolAttempt
		}
		t.Artifacts = mergeArtifacts(t.Artifacts, r.artifacts)
	}
	if r.err != nil {
		var missing *experiment.CredentialRequiredError
		var dependency *pythonexec.DependencyError
		var execution *pythonexec.ExecutionError
		switch {
		case errors.As(r.err, &dependency):
			requestResource(t, "information", "Python execution dependency unavailable: "+dependency.Error()+". Restore the configured Docker environment and answer when ready.")
		case errors.As(r.err, &execution):
			// Give the agent the actual failure logs and script to diagnose.
			t.ToolDone = true
			t.ToolAttempt = 0
			t.Input += "\nPython execution failed. Inspect the persisted execution artifacts and propose a corrected experiment if possible."
			t.Error = ""
		case errors.As(r.err, &missing):
			requestResource(t, "credential", "Provision credentials for "+missing.Source+" and report availability.")
		case errors.Is(r.err, context.Canceled):
			if t.Tool.Python != "" {
				t.ToolAttempt = 0
			}
			if t.Interruption == "" {
				t.Interruption = "controller stopped"
			}
		case errors.Is(r.err, context.DeadlineExceeded):
			if t.Tool.Python != "" {
				t.ToolAttempt = 0
			}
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
	t.ToolDone = true
	t.ToolAttempt = 0
	t.Error = ""
}

func toolPrompt(c model.Config) string {
	if !c.Tools.Compute && c.Tools.Python == nil && len(c.Tools.Sources) == 0 {
		return ""
	}
	var names []string
	for id, src := range c.Tools.Sources {
		description := id + " (" + src.Format + ")"
		if src.Acquisition != nil {
			allowlist, _ := json.Marshal(src.Acquisition.Parameters)
			description += " permitted query parameters " + string(allowlist)
			if src.Acquisition.ScheduleSeconds > 0 {
				description += " scheduled snapshot available as collection/" + id
			}
		}
		names = append(names, description)
	}
	sort.Strings(names)
	prompt := fmt.Sprintf("\nAllowed source IDs and formats: %v. Set tool to null for ordinary tasks. For acquisition set source and optional parameters [{key,values}] or batches of parameter arrays. Unused strings and arrays must be empty. Use exact source IDs and permitted query values.\n", names)
	if c.Tools.Python != nil {
		prompt += "Python is the primary computational research tool. Set python to the complete script and inputs to selectors task-id/artifact-name of direct dependencies or collection/source for scheduled snapshots. Inspect actual script, logs and outputs. A research turn may propose a corrected or new experiment with action=experiment, next_tool and next_prompt.\n" + pythonexec.Instructions + "\n"
	}
	if c.Tools.Compute && c.Tools.Python == nil {
		prompt += experiment.Instructions
	}
	return prompt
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
			isSummary := a.Name == "statistics" || a.Name == "output-statistics" || a.Name == "manifest" || a.Name == "stderr" || a.Name == "stdout" || a.Name == "script"
			if isSummary != priority || blind && a.Name != "dataset" && a.Name != "operator-file" {
				continue
			}
			if budget <= 0 {
				return out
			}
			if a.Encoding == "base64" {
				a.Content = fmt.Sprintf("[binary artifact, %d encoded bytes, SHA-256 %x]", len(a.Content), sha256.Sum256([]byte(a.Content)))
			} else {
				a.Content = clipped(a.Content, min(2048, budget))
			}
			budget -= len(a.Content) + len(a.Name)
			out = append(out, a)
		}
	}
	return out
}
