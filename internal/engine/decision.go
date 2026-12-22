package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"research-orchestrator/internal/model"
)

const queryParameterSchema = `{"type":"object","properties":{"key":{"type":"string"},"values":{"type":"array","items":{"type":"string"}}},"required":["key","values"],"additionalProperties":false}`
const toolSchema = `{"anyOf":[{"type":"null"},{"type":"object","properties":{
	"source":{"type":"string"},"input":{"type":"string"},"program":{"type":"string"},
	"python":{"type":"string"},"inputs":{"type":"array","items":{"type":"string"}},
	"parameters":{"type":"array","items":` + queryParameterSchema + `},
	"batches":{"type":"array","items":{"type":"array","items":` + queryParameterSchema + `}}
},"required":["source","input","program","python","inputs","parameters","batches"],"additionalProperties":false}]}`

var decisionSchema = json.RawMessage(`{
  "type": "object",
  "properties": {
    "action": {"type": "string", "enum": ["continue", "conclude", "insufficient", "request_input", "wait"]},
    "reason": {"type": "string"},
    "tasks": {"type": "array", "items": {
      "type": "object", "properties": {
        "id": {"type": "string"}, "role": {"type": "string"},
        "prompt": {"type": "string"}, "depends_on": {"type": "array", "items": {"type": "string"}},
        "alternative": {"type": "string"},
        "tool": ` + toolSchema + `
      }, "required": ["id", "role", "prompt", "depends_on", "alternative", "tool"], "additionalProperties": false
    }},
    "conclusion": {"type": "string"},
    "question": {"type": "string"},
    "request_kind": {"type": "string", "enum": ["none", "information", "decision", "credential", "permission", "file"]},
    "assessments": {"type": "array", "items": {"type": "object", "properties": {
      "hypothesis": {"type": "string"}, "outcome": {"type": "string", "enum": ["supported", "refuted", "inconclusive"]},
      "reason": {"type": "string"}, "evidence": {"type": "array", "items": {"type": "string"}},
      "verification": {"type": "array", "items": {"type": "string"}}
    }, "required": ["hypothesis", "outcome", "reason", "evidence", "verification"], "additionalProperties": false}},
    "gaps": {"type": "array", "items": {"type": "string"}}
  },
  "required": ["action", "reason", "tasks", "conclusion", "question", "request_kind", "assessments", "gaps"],
  "additionalProperties": false
}`)

var researchSchema = json.RawMessage(`{
  "type": "object",
  "properties": {
    "action": {"type": "string", "enum": ["findings", "request_input","experiment"]},
    "next_tool": ` + toolSchema + `,
    "next_prompt": {"type":"string"},
    "findings": {"type": "string"},
    "reason": {"type": "string"},
    "question": {"type": "string"},
    "request_kind": {"type": "string", "enum": ["none", "information", "decision", "credential", "permission", "file"]},
    "artifacts": {"type": "array", "items": {
      "type": "object", "properties": {
        "name": {"type": "string"},
        "format": {"type": "string", "enum": ["json", "csv", "md"]},
        "content": {"type": "string"}
      }, "required": ["name", "format", "content"], "additionalProperties": false
    }}
  },
  "required": ["action", "findings", "reason", "question", "request_kind", "artifacts","next_tool","next_prompt"],
  "additionalProperties": false
}`)

type researchOutcome struct {
	NextTool    *model.ToolCall  `json:"next_tool,omitempty"`
	NextPrompt  string           `json:"next_prompt,omitempty"`
	Action      string           `json:"action"`
	Findings    string           `json:"findings"`
	Reason      string           `json:"reason"`
	Question    string           `json:"question"`
	RequestKind string           `json:"request_kind"`
	Artifacts   []model.Artifact `json:"artifacts"`
}

func finishTask(project *model.State, task *model.Task, text string) {
	task.Result = text
	task.RequestKind = ""
	if strings.TrimSpace(text) == "" {
		blockTask(task, "runtime returned an empty result")
		return
	}
	if task.Kind == "research" {
		var outcome researchOutcome
		if err := decodeStrict(text, &outcome); err != nil {
			blockTask(task, "invalid research outcome: "+err.Error())
			return
		}
		kind, err := requestKind(outcome.Action, outcome.RequestKind)
		if err != nil {
			blockTask(task, "invalid research outcome: "+err.Error())
			return
		}
		if err := validateArtifacts(outcome.Artifacts); err != nil {
			blockTask(task, "invalid research artifacts: "+err.Error())
			return
		}
		for i := range outcome.Artifacts {
			artifact := outcome.Artifacts[i]
			if artifact.Name == "operator-file" || reservedToolArtifact(artifact.Name) {
				blockTask(task, "invalid research artifact: reserved name "+artifact.Name)
				return
			}
			outcome.Artifacts[i].Attempt = task.Attempts
		}
		if outcome.Action != "experiment" && (outcome.NextTool != nil || outcome.NextPrompt != "") {
			blockTask(task, "next_tool requires experiment action")
			return
		}
		switch {
		case outcome.Action == "findings" && strings.TrimSpace(outcome.Findings) != "" && outcome.Question == "":
			task.Status, task.Result = "done", outcome.Findings
			task.Artifacts = mergeArtifacts(task.Artifacts, outcome.Artifacts)
		case outcome.Action == "request_input" && strings.TrimSpace(outcome.Question) != "" && strings.TrimSpace(outcome.Reason) != "":
			task.RequestKind = kind
			task.Artifacts = mergeArtifacts(task.Artifacts, outcome.Artifacts)
			blockTask(task, outcome.Question)
		case outcome.Action == "experiment" && outcome.NextTool != nil && strings.TrimSpace(outcome.NextPrompt) != "" && strings.TrimSpace(outcome.Findings) != "" && outcome.Question == "":
			// A research agent can refine its own experiment. Validate the new
			// task with the same capability and dependency rules as planning.
			id := fmt.Sprintf("experiment-%d", len(project.Tasks))
			for findTask(project, id) != nil {
				id += "x"
			}
			deps := append(append([]string(nil), task.DependsOn...), task.ID)
			proposal := model.Proposal{ID: id, Role: task.Role, Prompt: outcome.NextPrompt, DependsOn: deps, Tool: outcome.NextTool}
			oldArtifacts := task.Artifacts
			task.Artifacts = mergeArtifacts(task.Artifacts, outcome.Artifacts)
			if err := validateProposals(project, task, []model.Proposal{proposal}); err != nil {
				task.Artifacts = oldArtifacts
				blockTask(task, "invalid follow-up experiment: "+err.Error())
				return
			}
			task.Status, task.Result = "done", outcome.Findings
			project.Tasks = append(project.Tasks, model.Task{ID: id, Role: task.Role, Kind: "research", Prompt: proposal.Prompt, DependsOn: deps, Tool: proposal.Tool, Status: "pending"})
		default:
			blockTask(task, "invalid research outcome: findings or justified question required")
		}
		return
	}
	decision, err := decodeDecision(text)
	if err == nil {
		err = validateDecision(project, task, decision)
	}
	if err != nil {
		blockTask(task, "invalid agent decision: "+err.Error())
		return
	}
	task.Status = "done"
	switch decision.Action {
	case "continue":
		applyAlternatives(project, decision.Tasks)
		for _, proposal := range decision.Tasks {
			project.Tasks = append(project.Tasks, model.Task{
				ID: proposal.ID, Role: proposal.Role, Prompt: proposal.Prompt, DependsOn: proposal.DependsOn,
				Kind: "research", Status: "pending", Tool: proposal.Tool, Alternative: proposal.Alternative,
			})
		}
	case "conclude":
		project.Status, project.Reason, project.Conclusion = "completed", decision.Reason, decision.Conclusion
	case "insufficient":
		project.Status, project.Reason, project.Conclusion = "insufficient", decision.Reason, decision.Conclusion
	case "request_input":
		task.RequestKind, _ = requestKind(decision.Action, decision.RequestKind)
		blockTask(task, decision.Question)
	case "wait":
		project.Status, project.Reason = "blocked", decision.Reason
	}
}

func blockTask(task *model.Task, reason string) {
	task.Status, task.Error = "blocked", reason
}

func decodeDecision(text string) (model.Decision, error) {
	var decision model.Decision
	err := decodeStrict(text, &decision)
	return decision, err
}

func decodeStrict(text string, target any) error {
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return errors.New("unexpected trailing decision data")
	}
	return nil
}

func validateDecision(project *model.State, task *model.Task, decision model.Decision) error {
	if task.Kind != "plan" && task.Kind != "review" {
		return errors.New("decision can only be made by a planner or reviewer")
	}
	if strings.TrimSpace(decision.Reason) == "" {
		return errors.New("decision reason required")
	}
	if decision.Action != "continue" && len(decision.Tasks) != 0 {
		return errors.New("tasks are only permitted for a continue decision")
	}
	if decision.Action != "request_input" && decision.Question != "" {
		return errors.New("a question requires request_input")
	}
	if decision.Action != "conclude" && decision.Action != "insufficient" && (len(decision.Assessments) != 0 || len(decision.Gaps) != 0) {
		return errors.New("hypothesis assessments and gaps are only permitted in terminal decisions")
	}
	if _, err := requestKind(decision.Action, decision.RequestKind); err != nil {
		return err
	}
	if err := validateQualityDecision(project, task, decision); err != nil {
		return err
	}
	switch decision.Action {
	case "continue":
		if decision.Conclusion != "" {
			return errors.New("conclusion must be empty for continue")
		}
		return validateProposals(project, task, decision.Tasks)
	case "conclude":
		if task.Kind != "review" || strings.TrimSpace(decision.Conclusion) == "" {
			return errors.New("conclusion requires a reviewer and nonempty conclusion text")
		}
		for _, previous := range project.Tasks {
			if previous.Kind == "research" && previous.Status == "done" && strings.TrimSpace(previous.Result) != "" {
				return nil
			}
		}
		return errors.New("conclusion requires completed research evidence")
	case "insufficient":
		return nil
	case "wait":
		if !project.Config.Quality.Enabled() || task.Kind != "review" || decision.Conclusion != "" {
			return errors.New("wait requires a quality-policy review and empty conclusion")
		}
		for _, previous := range project.Tasks {
			if previous.Kind == "research" && (previous.Status == "blocked" || previous.Status == "failed") {
				return nil
			}
		}
		return errors.New("wait requires unresolved research")
	case "request_input":
		if strings.TrimSpace(decision.Question) == "" || decision.Conclusion != "" {
			return errors.New("request_input requires a question and empty conclusion")
		}
		return nil
	default:
		return fmt.Errorf("unsupported action %q", decision.Action)
	}
}

func requestKind(action, kind string) (string, error) {
	if action != "request_input" {
		if kind == "" || kind == "none" {
			return "", nil
		}
		return "", errors.New("an operator request category requires request_input")
	}
	switch kind {
	case "":
		// Persisted responses from the earlier schema are informational requests.
		return "information", nil
	case "information", "decision", "credential", "permission", "file":
		return kind, nil
	default:
		return "", fmt.Errorf("invalid operator request category %q", kind)
	}
}

func validateArtifacts(artifacts []model.Artifact) error {
	seen := make(map[string]bool, len(artifacts))
	for _, artifact := range artifacts {
		if err := artifact.Validate(); err != nil {
			return err
		}
		if seen[artifact.Name] {
			return fmt.Errorf("duplicate artifact name %q", artifact.Name)
		}
		seen[artifact.Name] = true
	}
	return nil
}

func reservedToolArtifact(name string) bool {
	if strings.HasPrefix(name, "acquisition-page-") || strings.HasPrefix(name, "acquisition-record-") || strings.HasPrefix(name, "output-") || strings.HasPrefix(name, "snapshot-") {
		return true
	}
	switch name {
	case "manifest", "statistics", "computed", "dataset", "script", "stdout", "stderr", "dependencies":
		return true
	default:
		return false
	}
}

// Retain accepted evidence from an earlier partial result when an operator
// answer requires a new turn. Reprocessing the same attempt is idempotent.
func mergeArtifacts(previous, current []model.Artifact) []model.Artifact {
	merged := append([]model.Artifact(nil), previous...)
	type artifactKey struct {
		attempt int
		name    string
	}
	indices := make(map[artifactKey]int, len(merged))
	for i, artifact := range merged {
		indices[artifactKey{artifact.Attempt, artifact.Name}] = i
	}
	for _, artifact := range current {
		key := artifactKey{artifact.Attempt, artifact.Name}
		if i, ok := indices[key]; ok {
			merged[i] = artifact
		} else {
			indices[key] = len(merged)
			merged = append(merged, artifact)
		}
	}
	return merged
}

func validateProposals(project *model.State, current *model.Task, proposals []model.Proposal) error {
	if len(proposals) == 0 || len(proposals) > proposalCapacity(project) {
		return errors.New("proposal count outside remaining task budget")
	}
	existing := make(map[string]model.Task, len(project.Tasks))
	for _, task := range project.Tasks {
		existing[task.ID] = task
	}
	graph := make(map[string][]string, len(proposals))
	alternatives := make(map[string]string)
	for _, proposal := range proposals {
		if !model.ValidID(proposal.ID) || strings.HasPrefix(proposal.ID, "orchestrator-") || proposal.ID == "collection" && project.Config.Tools.Python != nil {
			return fmt.Errorf("invalid or reserved proposed task ID %q", proposal.ID)
		}
		if _, ok := existing[proposal.ID]; ok {
			return fmt.Errorf("task ID already exists: %q", proposal.ID)
		}
		if _, ok := graph[proposal.ID]; ok {
			return fmt.Errorf("duplicate proposed task ID %q", proposal.ID)
		}
		if _, ok := project.Config.Roles[proposal.Role]; !ok {
			return fmt.Errorf("unknown role %q", proposal.Role)
		}
		if strings.TrimSpace(proposal.Prompt) == "" {
			return fmt.Errorf("task %q requires a prompt", proposal.ID)
		}
		if duplicateProposal(project, proposal, proposals) {
			return fmt.Errorf("duplicate research proposal %q", proposal.ID)
		}
		if proposal.Alternative != "" {
			old, ok := existing[proposal.Alternative]
			if current.Kind != "review" || !ok || old.Kind != "research" || (old.Status != "blocked" && old.Status != "failed") {
				return fmt.Errorf("alternative %q must identify a blocked research task", proposal.Alternative)
			}
			if _, duplicate := alternatives[proposal.Alternative]; duplicate {
				return fmt.Errorf("multiple alternatives for task %q", proposal.Alternative)
			}
			alternatives[proposal.Alternative] = proposal.ID
		}
		if proposal.Tool != nil {
			if err := project.Config.Tools.ValidateCall(*proposal.Tool); err != nil {
				return fmt.Errorf("task %q: %w", proposal.ID, err)
			}
			if project.Config.Quality.Enabled() && proposal.Role == project.Config.Quality.VerifierRole && proposal.Tool.Input != "" {
				_, name, _ := strings.Cut(proposal.Tool.Input, "/")
				if name != "dataset" && name != "operator-file" {
					return fmt.Errorf("verification task %q requires raw input", proposal.ID)
				}
			}
		}
		graph[proposal.ID] = proposal.DependsOn
	}
	for _, proposal := range proposals {
		seen := make(map[string]bool)
		for _, dependency := range proposal.DependsOn {
			if seen[dependency] {
				return fmt.Errorf("duplicate dependency %q", dependency)
			}
			seen[dependency] = true
			if old, ok := existing[dependency]; ok {
				if old.Status != "done" && old.ID != current.ID {
					return fmt.Errorf("proposed task depends on unfinished task %q", dependency)
				}
				continue
			}
			if _, ok := graph[dependency]; !ok {
				return fmt.Errorf("unknown dependency %q", dependency)
			}
		}
		if err := validateToolDependency(proposal, existing, seen); err != nil {
			return err
		}
		if project.Config.Quality.Enabled() && proposal.Role == project.Config.Quality.VerifierRole {
			if len(proposal.DependsOn) == 0 {
				return fmt.Errorf("verification task %q requires evidence dependencies", proposal.ID)
			}
			hasEvidence := false
			for _, dependency := range proposal.DependsOn {
				if old, ok := existing[dependency]; ok && old.Kind == "research" && old.Role != proposal.Role {
					hasEvidence = true
				}
				for _, planned := range proposals {
					if planned.ID == dependency && planned.Role != proposal.Role {
						hasEvidence = true
					}
				}
			}
			if !hasEvidence {
				return fmt.Errorf("verification task %q requires an independent research dependency", proposal.ID)
			}
		}
	}
	for _, task := range project.Tasks {
		for _, dependency := range task.DependsOn {
			if _, replaced := alternatives[dependency]; !replaced {
				continue
			}
			if task.Status == "superseded" || alternatives[task.ID] != "" {
				continue
			}
			if task.Status != "pending" || reserved(&task) || task.ToolDone {
				return fmt.Errorf("cannot safely replace dependency of task %q", task.ID)
			}
		}
	}
	// Each proposal may only depend on completed tasks or others in this graph.
	// A DFS over the proposed subgraph suffices to detect cycles.
	visiting := make(map[string]bool)
	visited := make(map[string]bool)
	var visit func(string) bool
	visit = func(id string) bool {
		if visiting[id] {
			return false
		}
		if visited[id] {
			return true
		}
		visiting[id] = true
		for _, dependency := range graph[id] {
			if _, ok := graph[dependency]; ok && !visit(dependency) {
				return false
			}
		}
		visiting[id] = false
		visited[id] = true
		return true
	}
	for _, proposal := range proposals {
		if !visit(proposal.ID) {
			return fmt.Errorf("dependency cycle involving %q", proposal.ID)
		}
	}
	return nil
}

func validateToolDependency(proposal model.Proposal, existing map[string]model.Task, dependencies map[string]bool) error {
	if proposal.Tool == nil {
		return nil
	}
	selectors := append([]string(nil), proposal.Tool.Inputs...)
	if proposal.Tool.Input != "" {
		selectors = append(selectors, proposal.Tool.Input)
	}
	for _, selector := range selectors {
		id, name, ok := strings.Cut(selector, "/")
		if proposal.Tool.Python != "" && id == "collection" && ok && model.ValidID(name) {
			continue
		}
		if !ok || !model.ValidID(id) || !model.ValidID(name) || !dependencies[id] {
			return fmt.Errorf("tool input %q must identify an artifact of a direct dependency", selector)
		}
		if task, ok := existing[id]; ok {
			found := false
			for _, artifact := range task.Artifacts {
				if artifact.Name == name && (proposal.Tool.Python != "" || artifact.Format == "json" || artifact.Format == "csv") {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("tool input %q references a missing or unsupported artifact", selector)
			}
		}
	}
	return nil
}

func applyAlternatives(project *model.State, proposals []model.Proposal) {
	for _, proposal := range proposals {
		if proposal.Alternative == "" {
			continue
		}
		findTask(project, proposal.Alternative).Status = "superseded"
		for i := range project.Tasks {
			task := &project.Tasks[i]
			if task.Status != "pending" {
				continue
			}
			for j, dependency := range task.DependsOn {
				if dependency == proposal.Alternative {
					task.DependsOn[j] = proposal.ID
				}
			}
			if task.Tool != nil {
				id, name, _ := strings.Cut(task.Tool.Input, "/")
				if id == proposal.Alternative {
					task.Tool.Input = proposal.ID + "/" + name
				}
				for i, selector := range task.Tool.Inputs {
					id, name, _ := strings.Cut(selector, "/")
					if id == proposal.Alternative {
						task.Tool.Inputs[i] = proposal.ID + "/" + name
					}
				}
			}
		}
	}
}

func proposalCapacity(project *model.State) int {
	capacity := min(project.Config.Limits.MaxTasks-len(project.Tasks), project.Config.Limits.MaxTurns-project.Turns)
	if capacity > 1 {
		// Preserve space for a reviewer whenever both budgets allow it.
		capacity--
	}
	return max(0, capacity)
}
