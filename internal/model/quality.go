package model

import (
	"errors"
	"fmt"
	"strings"
)

// Quality opts a project into a hypothesis-level evidence and verification policy.
// The zero value preserves the existing research lifecycle.
type Quality struct {
	RequireExperiment bool              `json:"require_experiment,omitempty"`
	Hypotheses        map[string]string `json:"hypotheses,omitempty"`
	VerifierRole      string            `json:"verifier_role,omitempty"`
	MaxStagnantRounds int               `json:"max_stagnant_rounds,omitempty"`
}

func (q Quality) Enabled() bool {
	return q.RequireExperiment || len(q.Hypotheses) != 0 || q.VerifierRole != "" || q.MaxStagnantRounds != 0
}

func (q Quality) StagnantLimit() int {
	if q.MaxStagnantRounds == 0 {
		return 2
	}
	return q.MaxStagnantRounds
}

func (q Quality) Validate(c Config) error {
	if !q.Enabled() {
		return nil
	}
	if q.RequireExperiment && !c.Tools.Compute && c.Tools.Python == nil {
		return errors.New("empirical verification requires a configured experiment runtime")
	}
	if len(q.Hypotheses) == 0 {
		return errors.New("quality policy requires named hypotheses")
	}
	for id, hypothesis := range q.Hypotheses {
		if !ValidID(id) || strings.TrimSpace(hypothesis) == "" {
			return fmt.Errorf("invalid or empty hypothesis %q", id)
		}
	}
	if _, ok := c.Roles[q.VerifierRole]; !ok || q.VerifierRole == c.Planner || q.VerifierRole == c.Reviewer {
		return errors.New("quality policy requires a distinct configured verifier role")
	}
	if q.MaxStagnantRounds < 0 {
		return errors.New("max_stagnant_rounds cannot be negative")
	}
	return nil
}

// HypothesisAssessment is a reviewer's evidence-backed disposition of one
// configured hypothesis. Evidence and Verification hold durable task IDs.
type HypothesisAssessment struct {
	Hypothesis   string   `json:"hypothesis"`
	Outcome      string   `json:"outcome"`
	Reason       string   `json:"reason"`
	Evidence     []string `json:"evidence"`
	Verification []string `json:"verification"`
}
