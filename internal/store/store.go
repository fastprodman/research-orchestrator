// Package store manages durable project snapshots, artifacts and CLI controls.
package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"research-orchestrator/internal/model"
)

type Store struct {
	root string
}

func Open(root string) (*Store, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	// The lifetime OS lock is attached to the underlying lock file, including
	// when the directory is reached through different path aliases.
	return &Store{root: root}, nil
}

func (s *Store) Lock() (io.Closer, error) {
	return lockFile(filepath.Join(s.root, "orchestrator.lock"))
}

func (s *Store) SaveUsage(record model.UsageRecord) error {
	return writeJSON(filepath.Join(s.root, "usage.json"), record)
}

func (s *Store) ReadUsage() (model.UsageRecord, error) {
	var record model.UsageRecord
	content, err := os.ReadFile(filepath.Join(s.root, "usage.json"))
	if err != nil {
		return record, err
	}
	err = json.Unmarshal(content, &record)
	return record, err
}

func (s *Store) projectDir(id string) string {
	return filepath.Join(s.root, "projects", id)
}

func (s *Store) WorkDir(id string) string {
	return filepath.Join(s.projectDir(id), "artifacts")
}

func (s *Store) stateFile(id string) string {
	return filepath.Join(s.projectDir(id), "state.json")
}

func (s *Store) Create(id string, config model.Config) error {
	if !model.ValidID(id) {
		return fmt.Errorf("invalid project ID %q", id)
	}
	if err := config.Validate(); err != nil {
		return err
	}
	dir := s.projectDir(id)
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return err
	}
	if _, err := os.Stat(dir); err == nil {
		return fmt.Errorf("project %q already exists", id)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	staging, err := os.MkdirTemp(filepath.Dir(dir), ".create-")
	if err != nil {
		return err
	}
	// Any incomplete staging directory is ignored by List and remains
	// available for inspection. Publish the project only once it is ready.
	if err := os.Mkdir(filepath.Join(staging, "artifacts"), 0700); err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(staging, "state.json"), &model.State{ID: id, Config: config, Status: "ready", Tasks: []model.Task{}}); err != nil {
		return err
	}
	return renameWithRetry(staging, dir)
}

func (s *Store) Read(id string) (*model.State, error) {
	if !model.ValidID(id) {
		return nil, fmt.Errorf("invalid project ID %q", id)
	}
	data, err := os.ReadFile(s.stateFile(id))
	if err != nil {
		return nil, err
	}
	var state model.State
	if err = json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("read project %s: %w", id, err)
	}
	if state.ID != id {
		return nil, fmt.Errorf("snapshot project ID mismatch: %q", state.ID)
	}
	if err := validatePaths(&state); err != nil {
		return nil, err
	}
	if err := state.Config.Validate(); err != nil {
		return nil, fmt.Errorf("project %s: %w", id, err)
	}
	return &state, nil
}

func (s *Store) List() ([]*model.State, error) {
	entries, err := os.ReadDir(filepath.Join(s.root, "projects"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	states := make([]*model.State, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() || !model.ValidID(entry.Name()) {
			continue
		}
		state, err := s.Read(entry.Name())
		if err != nil {
			return nil, err
		}
		states = append(states, state)
	}
	return states, nil
}

// Save commits the snapshot before writing derived artifacts. Artifacts can be
// regenerated from the snapshot after interruption.
func (s *Store) Save(state *model.State) error {
	if err := validatePaths(state); err != nil {
		return err
	}
	path := s.stateFile(state.ID)
	previous, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil {
		history := filepath.Join(s.projectDir(state.ID), "history")
		if err := os.MkdirAll(history, 0700); err != nil {
			return err
		}
		if err := writeFile(filepath.Join(history, fmt.Sprintf("%020d.json", time.Now().UnixNano())), previous); err != nil {
			return err
		}
	}
	if err := writeJSON(path, state); err != nil {
		return err
	}
	return s.Export(state)
}

func (s *Store) Export(state *model.State) error {
	if err := validatePaths(state); err != nil {
		return err
	}
	dir := s.WorkDir(state.ID)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	for _, task := range state.Tasks {
		artifact := struct {
			Project string     `json:"project"`
			Task    model.Task `json:"task"`
		}{state.ID, task}
		// Exclude operator input from shared research artifacts.
		artifact.Task.Input = ""
		if err := writeJSON(filepath.Join(dir, task.ID+".json"), artifact); err != nil {
			return err
		}
		if len(task.Artifacts) > 0 {
			// Attempt-specific paths preserve provenance when an operator
			// explicitly restarts a task that produced partial artifacts.
			for _, dataset := range task.Artifacts {
				attempt := dataset.Attempt
				if attempt == 0 {
					attempt = task.Attempts
				}
				datasets := filepath.Join(dir, "datasets", task.ID, fmt.Sprintf("attempt-%d", attempt))
				if err := os.MkdirAll(datasets, 0700); err != nil {
					return err
				}
				if err := writeFile(filepath.Join(datasets, dataset.Name+"."+dataset.Format), []byte(dataset.Content)); err != nil {
					return err
				}
			}
		}
	}
	if state.Conclusion != "" {
		return writeFile(filepath.Join(dir, "conclusion.md"), []byte(state.Conclusion+"\n"))
	}
	return nil
}

func validatePaths(state *model.State) error {
	if !model.ValidID(state.ID) {
		return fmt.Errorf("invalid project ID %q", state.ID)
	}
	for _, task := range state.Tasks {
		if !model.ValidID(task.ID) {
			return fmt.Errorf("invalid task ID %q", task.ID)
		}
		seen := make(map[string]bool)
		for _, artifact := range task.Artifacts {
			if err := artifact.Validate(); err != nil {
				return fmt.Errorf("task %q: %w", task.ID, err)
			}
			if artifact.Attempt < 0 || artifact.Attempt > task.Attempts {
				return fmt.Errorf("task %q: invalid artifact attempt", task.ID)
			}
			attempt := artifact.Attempt
			if attempt == 0 {
				attempt = task.Attempts
			}
			key := fmt.Sprintf("%d/%s", attempt, artifact.Name)
			if seen[key] {
				return fmt.Errorf("task %q: duplicate artifact %q", task.ID, artifact.Name)
			}
			seen[key] = true
		}
	}
	return nil
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return writeFile(path, append(data, '\n'))
}

func writeFile(path string, data []byte) error {
	if existing, err := os.ReadFile(path); err == nil && bytes.Equal(existing, data) {
		return nil
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".write-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return renameWithRetry(file.Name(), path)
}

// On Windows a reader may temporarily hold the destination without sharing
// delete access. Wait briefly instead of terminating a scheduler on monitoring.
func renameWithRetry(source, destination string) error {
	var err error
	for attempt := 0; attempt < 10; attempt++ {
		if err = os.Rename(source, destination); err == nil {
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return err
}

type Control struct {
	Action string `json:"action"`
	TaskID string `json:"task_id,omitempty"`
	Input  string `json:"input,omitempty"`
}

// QueueControl lets a second CLI process request changes without modifying the
// scheduler-owned state. A command becomes visible only after a complete write.
func (s *Store) QueueControl(id string, control Control) error {
	state, err := s.Read(id)
	if err != nil {
		return err
	}
	if control.Action == "answer" && strings.TrimSpace(control.Input) == "" {
		return errors.New("answer must contain non-secret information")
	}
	if !apply(state, control) {
		return fmt.Errorf("control %q is not applicable to current project state", control.Action)
	}
	dir := filepath.Join(s.projectDir(id), "controls")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, fmt.Sprintf("%020d-", time.Now().UnixNano()))
	if err != nil {
		return err
	}
	path := file.Name()
	if err := file.Close(); err != nil {
		return err
	}
	defer os.Remove(path)
	return writeJSON(path+".json", control)
}

func (s *Store) ApplyControls(state *model.State) (bool, error) {
	dir := filepath.Join(s.projectDir(state.ID), "controls")
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	changed := false
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return changed, err
		}
		var control Control
		if err := json.Unmarshal(data, &control); err != nil {
			return changed, err
		}
		if apply(state, control) {
			if err := s.Save(state); err != nil {
				return changed, err
			}
			changed = true
		}
		if err := os.Remove(path); err != nil {
			return changed, err
		}
	}
	return changed, nil
}

func apply(state *model.State, control Control) bool {
	switch control.Action {
	case "pause":
		if state.Status == "ready" || state.Status == "running" {
			state.Status, state.Reason = "paused", "paused by operator"
			return true
		}
	case "resume":
		if state.Status == "paused" {
			state.Status, state.Reason = "ready", ""
			return true
		}
	case "answer", "credential", "permission", "retry", "restart":
		for i := range state.Tasks {
			task := &state.Tasks[i]
			if task.ID != control.TaskID || task.Status != "blocked" {
				continue
			}
			var decision model.Decision
			isQuestion := json.Unmarshal([]byte(task.Result), &decision) == nil &&
				decision.Action == "request_input" && decision.Question != "" && task.Error == decision.Question
			requestKind := task.RequestKind
			if requestKind == "" {
				requestKind = "information"
			}
			validResponse := control.Action == "answer" && (requestKind == "information" || requestKind == "decision") && strings.TrimSpace(control.Input) != "" ||
				control.Action == "credential" && requestKind == "credential" && (control.Input == "available" || control.Input == "unavailable") ||
				control.Action == "permission" && requestKind == "permission" && (control.Input == "allow" || control.Input == "deny")
			if isQuestion && validResponse {
				answer := strings.TrimSpace(control.Input)
				if control.Action == "credential" {
					answer = "External credential status: " + answer
				}
				if control.Action == "permission" {
					answer = "Operator decision: " + answer
				}
				if task.Input != "" {
					task.Input += "\n\n"
				}
				task.Input += "Question: " + decision.Question + "\nAnswer: " + answer
				task.PriorResult = task.Result
				task.ThreadID, task.TurnID, task.Result = "", "", ""
			} else if control.Action == "restart" && !isQuestion {
				task.ThreadID, task.TurnID, task.Result = "", "", ""
				task.Artifacts = nil
			} else if control.Action != "retry" || isQuestion {
				return false
			}
			task.RequestKind = ""
			task.Status, task.Error = "pending", ""
			if state.Status != "paused" {
				state.Status, state.Reason = "ready", ""
			}
			return true
		}
	}
	return false
}
