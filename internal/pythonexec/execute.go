// Package pythonexec runs general Python code in an isolated, bounded local
// Docker container using only explicitly provided input artifacts.
package pythonexec

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"research-orchestrator/internal/model"
)

//go:embed runner.py
var collector []byte

const Instructions = `Python tool calls execute in the configured local Linux Docker image without network access or host credentials. Supply the complete Python script and dependency artifact selectors task/name. Input files are read-only at /input/<task>/<name>.<format>, and /input/inputs.json lists their paths and SHA-256 digests. Write flat regular output files to /output using lowercase identifiers (stem length <=57) and extensions py, txt, json, csv, md, png, jpg, pdf, parquet or bin. The broker prefixes exported names with output-. Avoid symlinks, directories and temporary files under /output. The controller records script, stdout, stderr, dependencies and manifest; statistical outputs should be written as JSON or CSV. Perform network acquisition through configured source tools beforehand. Python packages must already be installed in the approved image. The execution has explicit CPU, memory, process, storage and wall-time limits.`

const maxLog = 64 * 1024
const maxInputs = 32
const maxInputBytes = 128 * 1024 * 1024

type DependencyError struct {
	Reason      string
	Unconfirmed bool
}

func (e *DependencyError) Error() string { return e.Reason }
func (e *DependencyError) Fatal() bool   { return e.Unconfirmed }

type ExecutionError struct {
	Reason   string
	ExitCode int
}

func (e *ExecutionError) Error() string { return e.Reason }

type provenance struct {
	Name    string `json:"name"`
	Format  string `json:"format"`
	SHA256  string `json:"sha256"`
	Path    string `json:"path,omitempty"`
	Attempt int    `json:"attempt,omitempty"`
}

type manifest struct {
	Version         int                `json:"version"`
	Program         string             `json:"program"`
	ImageID         string             `json:"image_id"`
	Config          model.PythonConfig `json:"config"`
	Status          string             `json:"status"`
	ExitCode        int                `json:"exit_code"`
	Reason          string             `json:"reason,omitempty"`
	Inputs          []provenance       `json:"inputs"`
	Outputs         []provenance       `json:"outputs"`
	StdoutTruncated bool               `json:"stdout_truncated"`
	StderrTruncated bool               `json:"stderr_truncated"`
}

type packageVersion struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type responseFile struct {
	Name string `json:"name"`
	Data string `json:"data"`
}

type envelope struct {
	ExitCode        *int             `json:"exit_code"`
	Stdout          string           `json:"stdout"`
	Stderr          string           `json:"stderr"`
	StdoutTruncated bool             `json:"stdout_truncated"`
	StderrTruncated bool             `json:"stderr_truncated"`
	Files           []responseFile   `json:"files"`
	Error           string           `json:"error"`
	PythonVersion   string           `json:"python_version"`
	Packages        []packageVersion `json:"packages"`
}

// Execute expects a stable jobID for a project/task, unchanged across retries.
// workDir is the trusted project workspace; only a new, dedicated staging
// directory is mounted. A host failure never grants additional capabilities.
func Execute(ctx context.Context, cfg model.PythonConfig, script string, inputs map[string]model.Artifact, jobID, workDir string) ([]model.Artifact, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := model.ValidatePythonScript(script); err != nil {
		return nil, err
	}
	binary, err := exec.LookPath("docker")
	if err != nil {
		return nil, &DependencyError{Reason: "Docker CLI is unavailable"}
	}
	return execute(ctx, cfg, script, inputs, jobID, workDir, dockerCommand{binary})
}

func execute(ctx context.Context, cfg model.PythonConfig, script string, inputs map[string]model.Artifact, jobID, workDir string, runner commandRunner) (artifacts []model.Artifact, resultErr error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := model.ValidatePythonScript(script); err != nil {
		return nil, err
	}
	if strings.TrimSpace(jobID) == "" || len(jobID) > 1024 || strings.TrimSpace(workDir) == "" || len(inputs) > maxInputs {
		return nil, errors.New("invalid Python job identity or input count")
	}
	workDir, err := filepath.Abs(workDir)
	if err == nil {
		workDir, err = filepath.EvalSymlinks(workDir)
	}
	if err != nil || strings.ContainsAny(workDir, ",\"\r\n") {
		return nil, errors.New("Python staging directory cannot be safely mounted")
	}
	identity := fmt.Sprintf("%x", sha256.Sum256([]byte(workDir+"\x00"+jobID)))
	name := "research-python-" + identity[:32]
	cfg = cfg.WithDefaults()
	ctx, cancel := context.WithTimeout(ctx, time.Duration(cfg.TimeoutSeconds)*time.Second)
	defer cancel()
	root := filepath.Join(workDir, ".python-"+identity[:32])
	existed, err := ownedStage(root, identity)
	if err != nil {
		return nil, &DependencyError{Reason: err.Error(), Unconfirmed: true}
	}
	safeToRemove := !existed
	defer func() {
		if safeToRemove {
			_ = os.RemoveAll(root)
		}
	}()
	configDir, err := os.MkdirTemp(root, "docker-config-")
	if err != nil {
		return nil, errors.New("cannot create dedicated Docker configuration directory")
	}
	defer os.RemoveAll(configDir)
	docker, err := findDocker(ctx, runner, configDir)
	if err != nil {
		if existed {
			return nil, &DependencyError{Reason: "Docker unavailable while reconciling earlier Python execution", Unconfirmed: true}
		}
		return nil, err
	}
	if err := docker.cleanup(ctx, name, identity); err != nil {
		safeToRemove = false
		return nil, &DependencyError{Reason: err.Error(), Unconfirmed: true}
	}
	safeToRemove = true
	if err := cleanStage(root, configDir); err != nil {
		return nil, err
	}
	image, err := docker.resolveImage(ctx, cfg.Image)
	if err != nil {
		return nil, err
	}
	inputDir := filepath.Join(root, "input")
	if err := os.Mkdir(inputDir, 0755); err != nil {
		return nil, err
	}
	staged, err := stageInputs(inputDir, script, inputs)
	if err != nil {
		return nil, err
	}
	// Once the approved image has resolved, all execution failures retain the
	// exact script and a provenance manifest for inspection and replication.
	record := manifest{Version: 1, Program: script, ImageID: image, Config: cfg, Status: "failed", ExitCode: -1, Inputs: staged, Outputs: []provenance{}}
	artifacts = []model.Artifact{{Name: "script", Format: "py", Content: script}}
	var id string
	creationAttempted := false
	defer func() {
		if creationAttempted {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
			var cleanupErr error
			if id != "" {
				cleanupErr = docker.remove(cleanupCtx, id, name, identity)
				if cleanupErr != nil {
					// Confirm whether the failed removal was nevertheless applied.
					cleanupErr = docker.cleanup(cleanupCtx, name, identity)
				}
			} else {
				cleanupErr = docker.cleanup(cleanupCtx, name, identity)
			}
			stop()
			if cleanupErr != nil {
				safeToRemove = false
				resultErr = &DependencyError{Reason: cleanupErr.Error(), Unconfirmed: true}
				record.Status, record.Reason = "failed", cleanupErr.Error()
			}
		}
		if resultErr != nil && record.Reason == "" {
			record.Reason = resultErr.Error()
		}
		for _, reserved := range []string{"stdout", "stderr", "dependencies"} {
			if !hasArtifact(artifacts, reserved) {
				if reserved == "dependencies" {
					artifacts = append(artifacts, model.Artifact{Name: reserved, Format: "json", Content: `{"available":false}`})
				} else {
					artifacts = append(artifacts, model.Artifact{Name: reserved, Format: "txt", Content: "(log unavailable)\n"})
				}
			}
		}
		for _, artifact := range artifacts {
			data, _ := artifactBytes(artifact)
			record.Outputs = append(record.Outputs, provenance{Name: artifact.Name, Format: artifact.Format, SHA256: hash(data)})
		}
		data, _ := json.MarshalIndent(record, "", "  ")
		artifacts = append(artifacts, model.Artifact{Name: "manifest", Format: "json", Content: string(data)})
	}()
	creationAttempted = true
	output, _, err := docker.run(ctx, 4096, createArgs(cfg, image, name, identity, inputDir)...)
	if ctx.Err() != nil {
		record.Status = "cancelled"
		return artifacts, ctx.Err()
	}
	if err != nil || !containerID.MatchString(strings.TrimSpace(string(output))) {
		return artifacts, &ExecutionError{Reason: "Docker could not create the isolated Python container", ExitCode: -1}
	}
	id = strings.TrimSpace(string(output))
	// The bounded collector transmits base64 data plus at most a few MiB of
	// package metadata/logs. Docker logging is disabled to avoid host disk use.
	transportLimit := base64.StdEncoding.EncodedLen(cfg.MaxOutputBytes) + 4*1024*1024
	output, _, err = docker.run(ctx, transportLimit, "container", "start", "--attach", id)
	if ctx.Err() != nil {
		record.Status = "cancelled"
		return artifacts, ctx.Err()
	}
	if err != nil {
		return artifacts, &ExecutionError{Reason: "Python container failed or exceeded its transport limit", ExitCode: -1}
	}
	collected, env, err := decodeEnvelope(output, cfg.MaxOutputBytes)
	artifacts = append(artifacts, collected...)
	if env.ExitCode != nil {
		record.ExitCode = *env.ExitCode
	}
	record.StdoutTruncated, record.StderrTruncated = env.StdoutTruncated, env.StderrTruncated
	if err != nil {
		return artifacts, &ExecutionError{Reason: err.Error(), ExitCode: record.ExitCode}
	}
	if env.Error != "" {
		return artifacts, &ExecutionError{Reason: "Python collector rejected or could not complete the run", ExitCode: record.ExitCode}
	}
	if record.ExitCode != 0 {
		return artifacts, &ExecutionError{Reason: fmt.Sprintf("Python script exited with status %d", record.ExitCode), ExitCode: record.ExitCode}
	}
	record.Status = "success"
	return artifacts, nil
}

func hash(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

// ownedStage makes the host staging path recoverable without ever deleting a
// directory whose ownership marker is absent or mismatched.
func ownedStage(root, identity string) (bool, error) {
	if err := os.Mkdir(root, 0700); err == nil {
		if err := os.WriteFile(filepath.Join(root, ".owner"), []byte(identity), 0600); err != nil {
			return false, errors.New("could not mark Python staging directory")
		}
		return false, nil
	} else if !errors.Is(err, os.ErrExist) {
		return false, errors.New("could not create Python staging directory")
	}
	info, err := os.Lstat(root)
	resolved, resolveErr := filepath.EvalSymlinks(root)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || resolveErr != nil || resolved != root {
		return true, errors.New("Python staging directory ownership could not be verified")
	}
	marker := filepath.Join(root, ".owner")
	info, err = os.Lstat(marker)
	if err != nil || !info.Mode().IsRegular() || info.Size() != int64(len(identity)) {
		return true, errors.New("Python staging directory ownership marker is invalid")
	}
	data, err := os.ReadFile(marker)
	if err != nil || string(data) != identity {
		return true, errors.New("Python staging directory belongs to another job")
	}
	return true, nil
}

func cleanStage(root, currentConfig string) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() == ".owner" || filepath.Join(root, entry.Name()) == currentConfig {
			continue
		}
		if entry.Name() != "input" && !strings.HasPrefix(entry.Name(), "docker-config-") {
			return errors.New("unexpected data in owned Python staging directory")
		}
		if err := os.RemoveAll(filepath.Join(root, entry.Name())); err != nil {
			return errors.New("could not clear stale Python staging files")
		}
	}
	return nil
}

func artifactBytes(artifact model.Artifact) ([]byte, error) {
	if artifact.Encoding == "base64" {
		return base64.StdEncoding.Strict().DecodeString(artifact.Content)
	}
	if artifact.Encoding != "" || !utf8.ValidString(artifact.Content) {
		return nil, errors.New("invalid input artifact encoding")
	}
	return []byte(artifact.Content), nil
}

func stageInputs(dir, script string, inputs map[string]model.Artifact) ([]provenance, error) {
	selectors := make([]string, 0, len(inputs))
	for selector := range inputs {
		selectors = append(selectors, selector)
	}
	sort.Strings(selectors)
	result := make([]provenance, 0, len(inputs))
	total := 0
	for _, selector := range selectors {
		task, name, ok := strings.Cut(selector, "/")
		artifact := inputs[selector]
		if !ok || !model.ValidID(task) || !model.ValidID(name) || name != artifact.Name || len(artifact.Content) > base64.StdEncoding.EncodedLen(maxInputBytes-total) {
			return nil, errors.New("invalid or oversized Python input selector")
		}
		if err := artifact.Validate(); err != nil {
			return nil, errors.New("Python input artifact failed validation")
		}
		data, err := artifactBytes(artifact)
		if err != nil || len(data) > maxInputBytes-total {
			return nil, errors.New("Python inputs exceed the data limit")
		}
		total += len(data)
		parent := filepath.Join(dir, task)
		if err := os.MkdirAll(parent, 0755); err != nil {
			return nil, err
		}
		filename := name + "." + artifact.Format
		if err := os.WriteFile(filepath.Join(parent, filename), data, 0644); err != nil {
			return nil, err
		}
		result = append(result, provenance{Name: selector, Format: artifact.Format, SHA256: hash(data), Path: "/input/" + task + "/" + filename, Attempt: artifact.Attempt})
	}
	index, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return nil, err
	}
	for _, file := range []struct{ name string; data []byte }{{"inputs.json", index}, {"script.py", []byte(script)}, {"runner.py", collector}} {
		if err := os.WriteFile(filepath.Join(dir, file.name), file.data, 0644); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func hasArtifact(artifacts []model.Artifact, name string) bool {
	for _, artifact := range artifacts {
		if artifact.Name == name {
			return true
		}
	}
	return false
}

func decodeEnvelope(data []byte, maxOutput int) ([]model.Artifact, envelope, error) {
	var response envelope
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&response) != nil || decoder.Decode(new(any)) != io.EOF || response.ExitCode == nil || *response.ExitCode < -128 || *response.ExitCode > 255 || len(response.Files) > 128 || len(response.Packages) > 4096 || len(response.PythonVersion) > 128 {
		return nil, response, errors.New("invalid bounded Python collector response")
	}
	var artifacts []model.Artifact
	for _, log := range []struct{ name, data string }{{"stdout", response.Stdout}, {"stderr", response.Stderr}} {
		decoded, err := decodeBounded(log.data, maxLog)
		if err != nil {
			return artifacts, response, errors.New("Python log exceeded its transport limit")
		}
		text := strings.ToValidUTF8(string(decoded), "\ufffd")
		if strings.TrimSpace(text) == "" {
			text = "(empty log)\n"
		}
		artifacts = append(artifacts, model.Artifact{Name: log.name, Format: "txt", Content: text})
	}
	for _, p := range response.Packages {
		if len(p.Name) > 256 || len(p.Version) > 256 {
			return artifacts, response, errors.New("Python package metadata exceeded bounds")
		}
	}
	dependencies := struct {
		PythonVersion string           `json:"python_version"`
		Packages      []packageVersion `json:"packages"`
	}{response.PythonVersion, response.Packages}
	dependencyData, _ := json.MarshalIndent(dependencies, "", "  ")
	artifacts = append(artifacts, model.Artifact{Name: "dependencies", Format: "json", Content: string(dependencyData)})
	remaining := maxOutput
	for _, file := range response.Files {
		stem, extension, ok := strings.Cut(file.Name, ".")
		name := "output-" + stem
		if !ok || !model.ValidID(stem) || !model.ValidID(name) || hasArtifact(artifacts, name) {
			return artifacts, response, errors.New("unsafe or duplicate Python output file name")
		}
		decoded, err := decodeBounded(file.Data, remaining)
		if err != nil {
			return artifacts, response, errors.New("Python outputs exceeded their data limit")
		}
		remaining -= len(decoded)
		artifact := model.Artifact{Name: name, Format: extension}
		switch extension {
		case "py", "txt", "json", "csv", "md":
			if !utf8.Valid(decoded) {
				return artifacts, response, errors.New("Python text output must be UTF-8")
			}
			artifact.Content = string(decoded)
		case "png", "jpg", "pdf", "parquet", "bin":
			if !binaryFormatMatches(extension, decoded) {
				return artifacts, response, errors.New("Python binary output does not match its format")
			}
			artifact.Content, artifact.Encoding = base64.StdEncoding.EncodeToString(decoded), "base64"
		default:
			return artifacts, response, errors.New("unsupported Python output format")
		}
		if err := artifact.Validate(); err != nil {
			return artifacts, response, errors.New("Python output artifact failed validation")
		}
		artifacts = append(artifacts, artifact)
	}
	return artifacts, response, nil
}

func decodeBounded(encoded string, remaining int) ([]byte, error) {
	if remaining < 0 || len(encoded) > base64.StdEncoding.EncodedLen(remaining) {
		return nil, errors.New("encoded result exceeds bounds")
	}
	data, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(data) > remaining {
		return nil, errors.New("decoded result exceeds bounds or is invalid")
	}
	return data, nil
}

func binaryFormatMatches(format string, data []byte) bool {
	switch format {
	case "png":
		return bytes.HasPrefix(data, []byte("\x89PNG\r\n\x1a\n"))
	case "jpg":
		return bytes.HasPrefix(data, []byte{0xff, 0xd8, 0xff})
	case "pdf":
		return bytes.HasPrefix(data, []byte("%PDF-"))
	case "parquet":
		return len(data) >= 8 && bytes.HasPrefix(data, []byte("PAR1")) && bytes.HasSuffix(data, []byte("PAR1"))
	case "bin":
		return len(data) != 0
	}
	return false
}
