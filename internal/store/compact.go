package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"research-orchestrator/internal/model"
)

const inlineTextMax = 4 * 1024

// These wire types retain the original snapshot layout and accept old inline
// strings. Only the potentially large text fields use a different encoding.
// The provider-neutral model always contains the fully hydrated data.
type diskState struct {
	model.State
	Tasks      []diskTask      `json:"tasks"`
	Conclusion json.RawMessage `json:"conclusion,omitempty"`
}

type diskTask struct {
	model.Task
	Prompt      json.RawMessage `json:"prompt"`
	Result      json.RawMessage `json:"result,omitempty"`
	PriorResult json.RawMessage `json:"prior_result,omitempty"`
	Input       json.RawMessage `json:"input,omitempty"`
	Error       json.RawMessage `json:"error,omitempty"`
	Alternative json.RawMessage `json:"alternative,omitempty"`
	Artifacts   []diskArtifact  `json:"artifacts,omitempty"`
}

type diskArtifact struct {
	model.Artifact
	Content json.RawMessage `json:"content,omitempty"`
	Path    string          `json:"path,omitempty"`
}

type blobReference struct {
	SHA256 string `json:"$sha256"`
	Bytes  int    `json:"bytes"`
	Path   string `json:"path,omitempty"` // Relative path in derived exports only.
}

func contentDigest(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

func validDigest(digest string) bool {
	if len(digest) != sha256.Size*2 {
		return false
	}
	for _, c := range digest {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func (s *Store) blobPath(project, digest string) string {
	return filepath.Join(s.projectDir(project), "blobs", digest)
}

func (s *Store) putBlob(project, content string) (blobReference, error) {
	ref := blobReference{SHA256: contentDigest(content), Bytes: len(content)}
	path := s.blobPath(project, ref.SHA256)
	info, err := os.Stat(path)
	if err == nil {
		// Existing content-addressed files are immutable. Repeated state
		// writes do not reopen or rewrite them; reads verify their digest.
		if !info.Mode().IsRegular() || info.Size() != int64(ref.Bytes) {
			return ref, errors.New("existing content blob has an invalid size or type")
		}
		return ref, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return ref, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return ref, err
	}
	return ref, writeFile(path, []byte(content))
}

func (s *Store) encodeText(project, content string, export, forceBlob, required bool) (json.RawMessage, error) {
	if content == "" && !required {
		return nil, nil
	}
	if !forceBlob && len(content) <= inlineTextMax {
		return json.Marshal(content)
	}
	ref, err := s.putBlob(project, content)
	if err != nil {
		return nil, err
	}
	if export {
		ref.Path = "../blobs/" + ref.SHA256
	}
	return json.Marshal(ref)
}

func (s *Store) decodeText(project string, raw json.RawMessage, cache map[string]string) (string, error) {
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return "", nil
	}
	if raw[0] == '"' {
		var text string
		err := json.Unmarshal(raw, &text)
		return text, err
	}
	var ref blobReference
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&ref); err != nil {
		return "", fmt.Errorf("decode content reference: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return "", errors.New("invalid trailing content reference data")
	}
	if !validDigest(ref.SHA256) || ref.Bytes < 0 || ref.Path != "" {
		return "", errors.New("invalid content reference")
	}
	if content, ok := cache[ref.SHA256]; ok {
		if len(content) != ref.Bytes {
			return "", fmt.Errorf("inconsistent content blob size %s", ref.SHA256)
		}
		return content, nil
	}
	path := s.blobPath(project, ref.SHA256)
	content, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read content blob %s: %w", ref.SHA256, err)
	}
	sum := sha256.Sum256(content)
	if len(content) != ref.Bytes || hex.EncodeToString(sum[:]) != ref.SHA256 {
		return "", fmt.Errorf("content blob %s failed integrity verification", ref.SHA256)
	}
	text := string(content)
	cache[ref.SHA256] = text
	return text, nil
}

func (s *Store) encodeTask(project string, task model.Task, export bool) (diskTask, error) {
	disk := diskTask{Task: task}
	// Input is private state and intentionally omitted from derived exports.
	for _, field := range []struct {
		value    string
		target   *json.RawMessage
		required bool
	}{
		{task.Prompt, &disk.Prompt, true}, {task.Result, &disk.Result, false},
		{task.PriorResult, &disk.PriorResult, false}, {task.Error, &disk.Error, false},
		{task.Alternative, &disk.Alternative, false},
	} {
		raw, err := s.encodeText(project, field.value, export, false, field.required)
		if err != nil {
			return diskTask{}, err
		}
		*field.target = raw
	}
	if !export {
		input, err := s.encodeText(project, task.Input, false, false, false)
		if err != nil {
			return diskTask{}, err
		}
		disk.Input = input
	}
	for _, artifact := range task.Artifacts {
		record := diskArtifact{Artifact: artifact}
		if export {
			record.Path = filepath.ToSlash(datasetPath(task, artifact))
			// Derived files contain the decoded bytes rather than their
			// canonical state representation.
			record.Encoding = ""
		} else {
			content, err := s.encodeText(project, artifact.Content, false, true, true)
			if err != nil {
				return diskTask{}, err
			}
			record.Content = content
		}
		disk.Artifacts = append(disk.Artifacts, record)
	}
	return disk, nil
}

func (s *Store) decodeTask(project string, disk diskTask, cache map[string]string) (model.Task, error) {
	task := disk.Task
	for _, field := range []struct {
		raw    json.RawMessage
		target *string
	}{
		{disk.Prompt, &task.Prompt}, {disk.Result, &task.Result},
		{disk.PriorResult, &task.PriorResult}, {disk.Input, &task.Input},
		{disk.Error, &task.Error}, {disk.Alternative, &task.Alternative},
	} {
		text, err := s.decodeText(project, field.raw, cache)
		if err != nil {
			return model.Task{}, err
		}
		*field.target = text
	}
	for _, record := range disk.Artifacts {
		if record.Path != "" {
			return model.Task{}, errors.New("dataset export path is not a state reference")
		}
		artifact := record.Artifact
		content, err := s.decodeText(project, record.Content, cache)
		if err != nil {
			return model.Task{}, err
		}
		artifact.Content = content
		task.Artifacts = append(task.Artifacts, artifact)
	}
	return task, nil
}

func (s *Store) encodeState(state *model.State) ([]byte, error) {
	disk := diskState{State: *state}
	if state.Tasks != nil {
		disk.Tasks = make([]diskTask, 0, len(state.Tasks))
	}
	for _, task := range state.Tasks {
		record, err := s.encodeTask(state.ID, task, false)
		if err != nil {
			return nil, fmt.Errorf("encode task %q: %w", task.ID, err)
		}
		disk.Tasks = append(disk.Tasks, record)
	}
	conclusion, err := s.encodeText(state.ID, state.Conclusion, false, false, false)
	if err != nil {
		return nil, err
	}
	disk.Conclusion = conclusion
	data, err := json.MarshalIndent(disk, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

func (s *Store) decodeState(id string, data []byte) (*model.State, error) {
	var disk diskState
	if err := json.Unmarshal(data, &disk); err != nil {
		return nil, err
	}
	if disk.ID != id {
		return nil, fmt.Errorf("snapshot project ID mismatch: %q", disk.ID)
	}
	state := disk.State
	cache := make(map[string]string)
	if disk.Tasks != nil {
		state.Tasks = make([]model.Task, 0, len(disk.Tasks))
	}
	for _, record := range disk.Tasks {
		task, err := s.decodeTask(id, record, cache)
		if err != nil {
			return nil, fmt.Errorf("decode task %q: %w", record.ID, err)
		}
		state.Tasks = append(state.Tasks, task)
	}
	conclusion, err := s.decodeText(id, disk.Conclusion, cache)
	if err != nil {
		return nil, err
	}
	state.Conclusion = conclusion
	return &state, nil
}
