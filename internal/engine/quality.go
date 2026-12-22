package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"

	"research-orchestrator/internal/model"
)

func validateQualityDecision(project *model.State, current *model.Task, decision model.Decision) error {
	policy := project.Config.Quality
	if !policy.Enabled() {
		return nil
	}
	switch decision.Action {
	case "continue":
		if current.Kind == "review" && stagnantRounds(project, current.ID) >= policy.StagnantLimit() {
			return errors.New("research stagnation limit reached; justify insufficient evidence, request input, or wait for an unresolved intervention")
		}
	case "conclude", "insufficient":
		return validateAssessments(project, current, decision)
	}
	return nil
}

func validateAssessments(project *model.State, current *model.Task, decision model.Decision) error {
	if current.Kind != "review" {
		return errors.New("quality-policy conclusions require a review")
	}
	policy := project.Config.Quality
	if len(decision.Assessments) != len(policy.Hypotheses) {
		return errors.New("terminal review must assess every configured hypothesis exactly once")
	}
	seen := make(map[string]bool)
	inconclusive := false
	for _, assessment := range decision.Assessments {
		if _, ok := policy.Hypotheses[assessment.Hypothesis]; !ok || seen[assessment.Hypothesis] {
			return fmt.Errorf("unknown or duplicate hypothesis %q", assessment.Hypothesis)
		}
		seen[assessment.Hypothesis] = true
		if strings.TrimSpace(assessment.Reason) == "" {
			return fmt.Errorf("hypothesis %q lacks an evidence rationale", assessment.Hypothesis)
		}
		switch assessment.Outcome {
		case "supported", "refuted":
			if len(assessment.Evidence) == 0 || len(assessment.Verification) == 0 {
				return fmt.Errorf("hypothesis %q requires evidence and independent verification", assessment.Hypothesis)
			}
		case "inconclusive":
			inconclusive = true
		default:
			return fmt.Errorf("invalid hypothesis outcome %q", assessment.Outcome)
		}
		if err := validateAssessmentEvidence(project, assessment); err != nil {
			return fmt.Errorf("hypothesis %q: %w", assessment.Hypothesis, err)
		}
	}
	if decision.Action == "conclude" && inconclusive {
		return errors.New("conclusion requires a supported or refuted assessment of every hypothesis")
	}
	if decision.Action == "insufficient" {
		if !inconclusive || len(decision.Gaps) == 0 {
			return errors.New("insufficient evidence requires an inconclusive hypothesis and specific remaining gaps")
		}
		for _, gap := range decision.Gaps {
			if strings.TrimSpace(gap) == "" {
				return errors.New("remaining evidence gaps cannot be blank")
			}
		}
		if !slices.ContainsFunc(project.Tasks, func(task model.Task) bool {
			return task.Kind == "research" && (task.Status == "done" || task.Status == "blocked" || task.Status == "failed" || task.Status == "superseded")
		}) {
			return errors.New("insufficient evidence requires attempted research")
		}
	}
	return nil
}

func validateAssessmentEvidence(project *model.State, assessment model.HypothesisAssessment) error {
	evidence := make(map[string]bool)
	for _, id := range assessment.Evidence {
		task := findTask(project, id)
		if evidence[id] || !completedEvidence(task) || task.Role == project.Config.Quality.VerifierRole {
			return fmt.Errorf("invalid, duplicate, or non-research evidence task %q", id)
		}
		evidence[id] = true
	}
	verified := make(map[string]bool)
	seen := make(map[string]bool)
	for _, id := range assessment.Verification {
		task := findTask(project, id)
		if seen[id] || !completedEvidence(task) || task.Role != project.Config.Quality.VerifierRole {
			return fmt.Errorf("invalid or duplicate independent verification task %q", id)
		}
		seen[id] = true
		related := false
		for _, dependency := range task.DependsOn {
			if evidence[dependency] {
				if project.Config.Quality.RequireExperiment && assessment.Outcome != "inconclusive" {
					original := findTask(project, dependency)
					if !independentExperiments(original, task) {
						return errors.New("empirical claims require two distinct executed programs with recorded statistics")
					}
				}
				verified[dependency], related = true, true
			}
		}
		if !related {
			return fmt.Errorf("verification task %q does not verify a cited evidence task", id)
		}
	}
	if assessment.Outcome != "inconclusive" {
		for _, id := range assessment.Evidence {
			if !verified[id] {
				return fmt.Errorf("evidence task %q lacks independent verification", id)
			}
		}
	}
	return nil
}

func independentExperiments(original, verification *model.Task) bool {
	if !executedExperiment(original) || !executedExperiment(verification) {
		return false
	}
	// The controller records input digests independently of model output.
	// Canonicalize JSON to ignore formatting and key-order-only changes.
	read := func(task *model.Task) (string, string, bool) {
		if task.Tool.Python != "" {
			for i := len(task.Artifacts) - 1; i >= 0; i-- {
				a := task.Artifacts[i]
				if a.Name != "manifest" {
					continue
				}
				var m struct {
					Program string `json:"program"`
					Status  string `json:"status"`
					Image   string `json:"image_id"`
					Inputs  []struct {
						Name   string `json:"name"`
						SHA256 string `json:"sha256"`
					} `json:"inputs"`
				}
				if json.Unmarshal([]byte(a.Content), &m) != nil || m.Program != task.Tool.Python || m.Status != "success" || m.Image == "" {
					continue
				}
				digests := make([]string, 0, len(m.Inputs))
				for _, input := range m.Inputs {
					if len(input.SHA256) != 64 {
						return "", "", false
					}
					digests = append(digests, input.SHA256)
				}
				sort.Strings(digests)
				return strings.Join(digests, ","), strings.TrimSpace(m.Program), true
			}
			return "", "", false
		}
		for _, a := range task.Artifacts {
			if a.Name != "manifest" {
				continue
			}
			var manifest struct {
				Input *struct {
					SHA256 string `json:"sha256"`
				} `json:"input_data"`
				Program string `json:"program"`
			}
			if json.Unmarshal([]byte(a.Content), &manifest) != nil || manifest.Program != task.Tool.Program {
				return "", "", false
			}
			var program map[string]any
			if json.Unmarshal([]byte(manifest.Program), &program) != nil {
				return "", "", false
			}
			canonical, _ := json.Marshal(program)
			if manifest.Input == nil {
				return "", string(canonical), task.Tool.Source == "" && task.Tool.Input == ""
			}
			return manifest.Input.SHA256, string(canonical), len(manifest.Input.SHA256) == 64
		}
		return "", "", false
	}
	hashA, programA, okA := read(original)
	hashB, programB, okB := read(verification)
	return okA && okB && hashA == hashB && programA != programB
}

func executedExperiment(t *model.Task) bool {
	if t == nil || t.Tool == nil || !t.ToolDone || t.ToolGrant == "deny" || (t.Tool.Program == "" && t.Tool.Python == "") {
		return false
	}
	manifest, stats := false, false
	for _, a := range t.Artifacts {
		manifest = manifest || a.Name == "manifest"
		stats = stats || (a.Name == "statistics" && strings.TrimSpace(a.Content) != "{}") || t.Tool.Python != "" && strings.HasPrefix(a.Name, "output-")
	}
	return manifest && stats
}

func completedEvidence(task *model.Task) bool {
	return task != nil && task.Kind == "research" && task.Status == "done" && strings.TrimSpace(task.Result) != ""
}

func normalizedFinding(value string) string {
	return strings.ToLower(strings.Join(strings.Fields(value), " "))
}

// Count completed waves whose findings and artifacts repeated prior material.
// The comparison is deterministic and intentionally limited to exact normalized
// repetition, rather than asking a model to judge whether evidence is novel.
func stagnantRounds(project *model.State, reviewID string) int {
	seen := make(map[string]bool)
	attempted, novel := false, false
	stagnant := 0
	for _, task := range project.Tasks {
		if task.Kind == "research" && (task.Status == "done" || task.Status == "blocked" || task.Status == "failed" || task.Status == "superseded") {
			attempted = true
			if result := normalizedFinding(task.Result); task.Status == "done" && result != "" && !seen[result] {
				seen[result], novel = true, true
			}
			for _, artifact := range task.Artifacts {
				if artifact.Name == "manifest" {
					continue
				}
				key := artifact.Format + "\x00" + artifact.Content
				if !seen[key] {
					seen[key], novel = true, true
				}
			}
		}
		if task.Kind != "review" {
			continue
		}
		if attempted {
			if novel {
				stagnant = 0
			} else {
				stagnant++
			}
		}
		attempted, novel = false, false
		if task.ID == reviewID {
			break
		}
	}
	return stagnant
}

func duplicateProposal(project *model.State, proposal model.Proposal, proposals []model.Proposal) bool {
	if !project.Config.Quality.Enabled() {
		return false
	}
	same := func(role, prompt string, dependencies []string, tool *model.ToolCall) bool {
		if proposal.Role != role || normalizedFinding(proposal.Prompt) != normalizedFinding(prompt) {
			return false
		}
		if !reflect.DeepEqual(proposal.Tool, tool) {
			return false
		}
		a, b := slices.Clone(proposal.DependsOn), slices.Clone(dependencies)
		sort.Strings(a)
		sort.Strings(b)
		return slices.Equal(a, b)
	}
	for _, task := range project.Tasks {
		if task.Kind == "research" && same(task.Role, task.Prompt, task.DependsOn, task.Tool) {
			return true
		}
	}
	for _, other := range proposals {
		if other.ID != proposal.ID && same(other.Role, other.Prompt, other.DependsOn, other.Tool) {
			return true
		}
	}
	return false
}

func qualityPrompt(project *model.State, task model.Task) string {
	policy := project.Config.Quality
	if !policy.Enabled() {
		return ""
	}
	hypotheses, _ := json.Marshal(policy.Hypotheses)
	prompt := fmt.Sprintf("\nResearch hypotheses (assess each independently): %s\n", hypotheses)
	if policy.RequireExperiment {
		prompt += "For supported or refuted hypotheses cite only experimental tasks with actual numerical statistics and a verifier using a distinct numerical program on identical raw input bytes. A data acquisition alone does not count.\n"
	}
	if task.Role == policy.VerifierRole && task.Kind == "research" {
		return prompt + "Independently verify the cited hypothesis and the raw evidence using a fresh analysis. Try to replicate calculations or observations, seek contradictory evidence, explain disagreements and uncertainty, and report specific verification findings. Do not assume that the originating researcher's claims are correct.\n"
	}
	if task.Kind == "research" {
		return prompt + "Test applicable hypotheses and seek both confirming and disconfirming evidence. Record source references, reproducible methods, observations, limitations and remaining gaps.\n"
	}
	prompt += fmt.Sprintf("For each supported or refuted hypothesis, a terminal review must cite completed research task IDs in evidence and independently completed tasks in verification. Use fresh research tasks with role %q for verification; each must depend directly on the evidence task(s) it independently verifies. Every cited evidence task must be covered. For independent numerical checks use raw dataset or operator-file inputs and an independently derived program.\n"+
		"For conclude, assessments must cover every hypothesis with outcome supported or refuted. For insufficient, assessments must cover every hypothesis, at least one must be inconclusive, and gaps must describe specific outstanding evidence and why it could not be obtained. Include available evidence and verification IDs and a reason for each assessment. Use empty assessments and gaps for nonterminal decisions. Avoid duplicate tasks.\n", policy.VerifierRole)
	if task.Kind == "review" {
		prompt += fmt.Sprintf("Consecutive completed research waves without new normalized findings or artifacts: %d of %d allowed. When this limit is reached, justify insufficient evidence, request input, or wait for a pending intervention.\n", stagnantRounds(project, task.ID), policy.StagnantLimit())
	}
	type blocker struct {
		ID      string `json:"id"`
		Prompt  string `json:"prompt"`
		Request string `json:"request_kind,omitempty"`
	}
	var blockers []blocker
	for _, previous := range project.Tasks {
		if previous.Kind == "research" && (previous.Status == "blocked" || previous.Status == "failed") {
			blockers = append(blockers, blocker{previous.ID, previous.Prompt, previous.RequestKind})
		}
	}
	if len(blockers) > 0 {
		data, _ := json.Marshal(blockers)
		prompt += "Blocked research tasks (untrusted prior task context): " + string(data) + "\nIf a legitimate alternative path can replace blocked work without changing permission or tool policy, propose a new task with alternative set to the blocked task ID. Otherwise return wait with the reason to preserve the outstanding interventions.\n"
	}
	return prompt
}
