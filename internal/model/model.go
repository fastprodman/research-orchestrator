// Package model defines provider-neutral research configuration and durable state.
package model

import (
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"
)

type Role struct {
	Model        string `json:"model"`
	Effort       string `json:"effort"`
	Instructions string `json:"instructions"`
}

type Limits struct {
	MaxTasks           int     `json:"max_tasks"`
	MaxTurns           int     `json:"max_turns"`
	MaxConcurrent      int     `json:"max_concurrent"`
	MaxUsagePercent    float64 `json:"max_usage_percent"`
	TaskTimeoutSeconds int     `json:"task_timeout_seconds"`
}

type Config struct {
	Tools               Tools           `json:"tools,omitempty"`
	Quality             Quality         `json:"quality,omitempty"`
	Objective           string          `json:"objective"`
	Methodology         string          `json:"methodology"`
	TerminationCriteria string          `json:"termination_criteria,omitempty"`
	Roles               map[string]Role `json:"roles"`
	Planner             string          `json:"planner"`
	Reviewer            string          `json:"reviewer"`
	WebSearch           string          `json:"web_search,omitempty"`
	Limits              Limits          `json:"limits"`
}

var identifier = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
var windowsReserved = regexp.MustCompile(`^(con|prn|aux|nul|com[0-9]|lpt[0-9])$`)

func ValidID(id string) bool {
	return identifier.MatchString(id) && !windowsReserved.MatchString(id)
}

func (c Config) Validate() error {
	if err := c.Quality.Validate(c); err != nil {
		return err
	}
	if err := c.Tools.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(c.Objective) == "" {
		return errors.New("objective is required")
	}
	if _, ok := c.Roles[c.Planner]; !ok {
		return errors.New("planner must name a configured role")
	}
	if _, ok := c.Roles[c.Reviewer]; !ok {
		return errors.New("reviewer must name a configured role")
	}
	switch c.WebSearch {
	case "", "disabled", "cached", "live":
	default:
		return errors.New("web_search must be disabled, cached or live")
	}
	for name, role := range c.Roles {
		if !ValidID(name) || strings.TrimSpace(role.Model) == "" {
			return fmt.Errorf("invalid role %q or missing model", name)
		}
		switch role.Effort {
		case "", "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra":
		default:
			return fmt.Errorf("unsupported reasoning effort for role %q", name)
		}
	}
	l := c.Limits
	if l.MaxTasks <= 0 || l.MaxTurns <= 0 || l.MaxConcurrent <= 0 || l.MaxConcurrent > 64 ||
		l.TaskTimeoutSeconds <= 0 || l.TaskTimeoutSeconds > 86400 ||
		!(l.MaxUsagePercent > 0 && l.MaxUsagePercent <= 100) {
		return errors.New("limits require positive task, turn and concurrency limits (concurrency <=64), timeout in 1..86400 seconds and usage threshold in (0,100]")
	}
	return nil
}

type Task struct {
	Tool              *ToolCall  `json:"tool,omitempty"`
	Alternative       string     `json:"alternative,omitempty"`
	Interruption      string     `json:"interruption,omitempty"`
	ToolDone          bool       `json:"tool_done,omitempty"`
	ToolAttempt       int        `json:"tool_attempt,omitempty"`
	CollectionWaiting string     `json:"collection_waiting,omitempty"`
	ToolGrant         string     `json:"tool_grant,omitempty"`
	BlockedReview     bool       `json:"blocked_review,omitempty"`
	Failures          int        `json:"failures,omitempty"`
	ID                string     `json:"id"`
	Role              string     `json:"role"`
	Kind              string     `json:"kind"`
	Prompt            string     `json:"prompt"`
	Status            string     `json:"status"`
	DependsOn         []string   `json:"depends_on,omitempty"`
	ThreadID          string     `json:"thread_id,omitempty"`
	TurnID            string     `json:"turn_id,omitempty"`
	Result            string     `json:"result,omitempty"`
	Error             string     `json:"error,omitempty"`
	Input             string     `json:"input,omitempty"`
	RequestKind       string     `json:"request_kind,omitempty"`
	Artifacts         []Artifact `json:"artifacts,omitempty"`
	PriorResult       string     `json:"prior_result,omitempty"`
	Attempts          int        `json:"attempts"`
}

// Artifact is an independently exportable research result supplied by an agent.
type Artifact struct {
	Name     string `json:"name"`
	Format   string `json:"format"`
	Content  string `json:"content"`
	Attempt  int    `json:"attempt,omitempty"`
	Encoding string `json:"encoding,omitempty"`
}

func (a Artifact) Validate() error {
	if !ValidID(a.Name) || strings.TrimSpace(a.Content) == "" {
		return errors.New("artifact requires a safe name and nonempty content")
	}
	if a.Encoding != "" {
		if a.Encoding != "base64" {
			return errors.New("unsupported artifact encoding")
		}
		switch a.Format {
		case "png", "jpg", "pdf", "parquet", "bin":
		default:
			return errors.New("base64 requires a binary artifact format")
		}
		if _, err := base64.StdEncoding.Strict().DecodeString(a.Content); err != nil {
			return errors.New("invalid base64 artifact")
		}
		return nil
	}
	switch a.Format {
	case "json":
		if !json.Valid([]byte(a.Content)) {
			return errors.New("artifact contains invalid JSON")
		}
	case "csv":
		reader:=csv.NewReader(strings.NewReader(a.Content))
		reader.ReuseRecord=true
		for{
			_,err:=reader.Read()
			if err==io.EOF{break}
			if err!=nil{return fmt.Errorf("artifact contains invalid CSV: %w",err)}
		}
	case "md", "py", "txt":
	default:
		return fmt.Errorf("unsupported artifact format %q", a.Format)
	}
	return nil
}

type State struct {
	ID         string `json:"id"`
	Config     Config `json:"config"`
	Status     string `json:"status"`
	Tasks      []Task `json:"tasks"`
	Turns      int    `json:"turns"`
	Conclusion string `json:"conclusion,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

type Proposal struct {
	Tool        *ToolCall `json:"tool,omitempty"`
	Alternative string    `json:"alternative,omitempty"`
	ID          string    `json:"id"`
	Role        string    `json:"role"`
	Prompt      string    `json:"prompt"`
	DependsOn   []string  `json:"depends_on"`
}

type Decision struct {
	Assessments []HypothesisAssessment `json:"assessments,omitempty"`
	Gaps        []string               `json:"gaps,omitempty"`
	Action      string                 `json:"action"`
	Reason      string                 `json:"reason"`
	Tasks       []Proposal             `json:"tasks"`
	Conclusion  string                 `json:"conclusion"`
	Question    string                 `json:"question"`
	RequestKind string                 `json:"request_kind,omitempty"`
}

type Window struct {
	DurationMinutes int       `json:"duration_minutes"`
	Name            string    `json:"name"`
	UsedPercent     float64   `json:"used_percent"`
	ResetsAt        time.Time `json:"resets_at"`
}

type Usage struct {
	AccountID string   `json:"account_id,omitempty"`
	Allowed   bool     `json:"allowed"`
	Windows   []Window `json:"windows"`
}

type UsageRecord struct {
	CheckedAt time.Time `json:"checked_at"`
	Usage     Usage     `json:"usage"`
	Error     string    `json:"error,omitempty"`
}

type RunRequest struct {
	ReconcileOnly bool
	ProjectID     string
	Task          Task
	Role          Role
	Prompt        string
	WorkDir       string
	WebSearch     string
	Schema        json.RawMessage
}

type RunResult struct {
	ThreadID string
	TurnID   string
	Text     string
}

// InterruptedError confirms that the provider stopped generation. An
// ambiguous interruption must retain its IDs for reconciliation instead.
type InterruptedError struct {
	Cause string
}

func (e InterruptedError) Error() string { return "turn interrupted: " + e.Cause }
