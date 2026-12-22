// Package collection runs configured deterministic acquisitions without
// agent turns. Completed snapshots and acquisition checkpoints are retained.
package collection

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
	"strconv"
	"strings"
	"time"

	"research-orchestrator/internal/model"
)

const storageVersion = 1

type artifactRef struct {
	Name   string `json:"name"`
	Format string `json:"format"`
	SHA256 string `json:"sha256"`
	Bytes  int    `json:"bytes"`
}

type runManifest struct {
	Version      int           `json:"version"`
	Project      string        `json:"project"`
	Source       string        `json:"source"`
	ConfigDigest string        `json:"config_sha256"`
	Bucket       int64         `json:"bucket_unix"`
	CompletedAt  time.Time     `json:"completed_at"`
	Artifacts    []artifactRef `json:"artifacts"`
}

type checkpoint struct {
	Version      int           `json:"version"`
	Project      string        `json:"project"`
	Source       string        `json:"source"`
	ConfigDigest string        `json:"config_sha256"`
	Bucket       int64         `json:"bucket_unix"`
	Artifacts    []artifactRef `json:"artifacts"`
}

type tracker struct {
	Version      int       `json:"version"`
	Project      string    `json:"project"`
	Source       string    `json:"source"`
	ConfigDigest string    `json:"config_sha256"`
	ActiveBucket *int64    `json:"active_bucket_unix,omitempty"`
	LatestBucket *int64    `json:"latest_bucket_unix,omitempty"`
	LatestDigest string    `json:"latest_manifest_sha256,omitempty"`
	Attempts     int       `json:"attempts"`
	NextAt       time.Time `json:"next_at,omitempty"`
	Status       string    `json:"status"`
	LastError    string    `json:"last_error,omitempty"`
}

type repository struct {
	project, source, digest string
	base, generation        string
}

func digestBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func validDigest(value string) bool {
	if len(value) != 64 || strings.ToLower(value) != value {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func newRepository(root, project, source string, config model.Source) (repository, error) {
	if !model.ValidID(project) || !model.ValidID(source) {
		return repository{}, errors.New("invalid scheduled project or source ID")
	}
	if err := config.Validate(); err != nil {
		return repository{}, fmt.Errorf("invalid scheduled source: %w", err)
	}
	if config.Acquisition == nil || config.Acquisition.ScheduleSeconds <= 0 {
		return repository{}, errors.New("source has no acquisition schedule")
	}
	if config.RequirePermission {
		return repository{}, errors.New("scheduled acquisition requires explicit source access in project configuration")
	}
	canonical, err := json.Marshal(config)
	if err != nil {
		return repository{}, err
	}
	digest := digestBytes(canonical)
	base := filepath.Join(root, "collections", "projects", project, source)
	return repository{project, source, digest, base, filepath.Join(base, digest)}, nil
}

func (r repository) runDir(bucket int64) string {
	return filepath.Join(r.generation, "runs", strconv.FormatInt(bucket, 10))
}

func (r repository) writeConfiguration(config model.Source) error {
	canonical, err := json.Marshal(config)
	if err != nil {
		return err
	}
	if digestBytes(canonical) != r.digest {
		return errors.New("scheduled source configuration changed")
	}
	return writeJSON(filepath.Join(r.generation, "configuration.json"), config, true)
}

func (r repository) loadTracker() (tracker, error) {
	path := filepath.Join(r.generation, "state.json")
	var state tracker
	err := readJSON(path, &state)
	if errors.Is(err, os.ErrNotExist) {
		return tracker{Version: storageVersion, Project: r.project, Source: r.source, ConfigDigest: r.digest, Status: "ready"}, nil
	}
	if err != nil {
		return tracker{}, err
	}
	if state.Version != storageVersion || state.Project != r.project || state.Source != r.source ||
		state.ConfigDigest != r.digest || state.Attempts < 0 || state.Attempts > maxAttempts ||
		(state.LatestBucket == nil) != (state.LatestDigest == "") ||
		state.LatestBucket != nil && (*state.LatestBucket < 0 || !validDigest(state.LatestDigest)) ||
		state.ActiveBucket != nil && (*state.ActiveBucket < 0 || state.Attempts == 0 || state.LatestBucket != nil && *state.ActiveBucket <= *state.LatestBucket) ||
		state.NextAt.IsZero() {
		return tracker{}, errors.New("scheduled acquisition tracker is inconsistent")
	}
	return state, nil
}

func (r repository) saveTracker(state tracker) error {
	return writeJSON(filepath.Join(r.generation, "state.json"), state, false)
}

func (r repository) loadCheckpoint(bucket int64) (checkpoint, error) {
	var state checkpoint
	err := readJSON(filepath.Join(r.runDir(bucket), "checkpoint.json"), &state)
	if errors.Is(err, os.ErrNotExist) {
		return checkpoint{Version: storageVersion, Project: r.project, Source: r.source, ConfigDigest: r.digest, Bucket: bucket}, nil
	}
	if err != nil {
		return checkpoint{}, err
	}
	if state.Version != storageVersion || state.Project != r.project || state.Source != r.source ||
		state.ConfigDigest != r.digest || state.Bucket != bucket {
		return checkpoint{}, errors.New("scheduled acquisition checkpoint is inconsistent")
	}
	return state, nil
}

func (r repository) saveCheckpoint(state checkpoint) error {
	return writeJSON(filepath.Join(r.runDir(state.Bucket), "checkpoint.json"), state, false)
}

func (r repository) blobPath(ref artifactRef) string {
	return filepath.Join(r.base, "blobs", ref.SHA256)
}

func (r repository) putArtifact(artifact model.Artifact) (artifactRef, error) {
	if err := validateArtifact(artifact); err != nil {
		return artifactRef{}, err
	}
	data := []byte(artifact.Content)
	ref := artifactRef{Name: artifact.Name, Format: artifact.Format, SHA256: digestBytes(data), Bytes: len(data)}
	return ref, writeFile(r.blobPath(ref), data, true)
}

func validateArtifact(artifact model.Artifact) error {
	if !model.ValidID(artifact.Name) || artifact.Attempt != 0 || artifact.Encoding != "" ||
		(artifact.Format != "json" && artifact.Format != "csv") || len(artifact.Content) > model.MaxAcquisitionBytes {
		return errors.New("invalid collection artifact metadata")
	}
	if err := artifact.Validate(); err != nil {
		// Avoid disclosing raw parse errors from external datasets.
		return errors.New("invalid collection artifact data")
	}
	return nil
}

func (r repository) loadArtifact(ref artifactRef) (model.Artifact, error) {
	if !validDigest(ref.SHA256) || ref.Bytes <= 0 || ref.Bytes > model.MaxAcquisitionBytes || !model.ValidID(ref.Name) ||
		(ref.Format != "json" && ref.Format != "csv") {
		return model.Artifact{}, errors.New("invalid collection artifact reference")
	}
	file, err := os.Open(r.blobPath(ref))
	if err != nil {
		return model.Artifact{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != int64(ref.Bytes) {
		return model.Artifact{}, errors.New("collection artifact size or type is inconsistent")
	}
	data, err := io.ReadAll(io.LimitReader(file, int64(ref.Bytes)+1))
	if err != nil || len(data) != ref.Bytes || digestBytes(data) != ref.SHA256 {
		return model.Artifact{}, errors.New("collection artifact failed integrity verification")
	}
	artifact := model.Artifact{Name: ref.Name, Format: ref.Format, Content: string(data)}
	return artifact, validateArtifact(artifact)
}

func (r repository) loadArtifacts(refs []artifactRef) ([]model.Artifact, error) {
	seen := map[string]bool{}
	artifacts := make([]model.Artifact, 0, len(refs))
	for _, ref := range refs {
		if seen[ref.Name] {
			return nil, errors.New("duplicate collection artifact")
		}
		seen[ref.Name] = true
		a, err := r.loadArtifact(ref)
		if err != nil {
			return nil, err
		}
		artifacts = append(artifacts, a)
	}
	return artifacts, nil
}

func (r repository) storeArtifacts(artifacts []model.Artifact) ([]artifactRef, error) {
	refs := make([]artifactRef, 0, len(artifacts))
	seen := map[string]bool{}
	for _, a := range artifacts {
		if seen[a.Name] {
			return nil, errors.New("duplicate collection output")
		}
		seen[a.Name] = true
		ref, err := r.putArtifact(a)
		if err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	return refs, nil
}

func (r repository) writeManifest(bucket int64, completed time.Time, refs []artifactRef) (string, error) {
	manifest := runManifest{Version: storageVersion, Project: r.project, Source: r.source,
		ConfigDigest: r.digest, Bucket: bucket, CompletedAt: completed.UTC(), Artifacts: refs}
	data, err := encodeJSON(manifest)
	if err != nil {
		return "", err
	}
	if err := writeFile(filepath.Join(r.runDir(bucket), "manifest.json"), data, true); err != nil {
		return "", err
	}
	return digestBytes(data), nil
}

func (r repository) readManifest(bucket int64, expectedDigest string) (runManifest, string, error) {
	data, err := os.ReadFile(filepath.Join(r.runDir(bucket), "manifest.json"))
	if err != nil {
		return runManifest{}, "", err
	}
	digest := digestBytes(data)
	if expectedDigest != "" && digest != expectedDigest {
		return runManifest{}, "", errors.New("collection manifest failed integrity verification")
	}
	var manifest runManifest
	if err := decodeJSON(data, &manifest); err != nil {
		return runManifest{}, "", err
	}
	if manifest.Version != storageVersion || manifest.Project != r.project || manifest.Source != r.source ||
		manifest.ConfigDigest != r.digest || manifest.Bucket != bucket || manifest.CompletedAt.IsZero() || len(manifest.Artifacts) == 0 {
		return runManifest{}, "", errors.New("collection manifest is inconsistent")
	}
	seen := map[string]bool{}
	for _, ref := range manifest.Artifacts {
		if seen[ref.Name] || !validDigest(ref.SHA256) || !model.ValidID(ref.Name) ||
			ref.Bytes <= 0 || ref.Bytes > model.MaxAcquisitionBytes || (ref.Format != "json" && ref.Format != "csv") {
			return runManifest{}, "", errors.New("invalid collection manifest artifact")
		}
		seen[ref.Name] = true
	}
	if !seen["manifest"] {
		return runManifest{}, "", errors.New("collection is missing acquisition provenance")
	}
	return manifest, digest, nil
}

func (m runManifest) dataset() (artifactRef, bool) {
	for _, ref := range m.Artifacts {
		if ref.Name == "dataset" {
			return ref, true
		}
	}
	return artifactRef{}, false
}

func encodeJSON(value any) ([]byte, error) {
	data, err := json.MarshalIndent(value, "", "  ")
	return append(data, '\n'), err
}

func writeJSON(path string, value any, immutable bool) error {
	data, err := encodeJSON(value)
	if err != nil {
		return err
	}
	return writeFile(path, data, immutable)
}

// Each metadata pointer is committed by atomic replacement. Name resolution
// only uses validated IDs, numeric buckets and computed hexadecimal digests.
func writeFile(path string, data []byte, immutable bool) error {
	previous, err := os.ReadFile(path)
	if err == nil {
		if bytes.Equal(previous, data) {
			return nil
		}
		if immutable {
			return errors.New("immutable collection output already exists with different content")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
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
	for attempt := 0; attempt < 10; attempt++ {
		err = os.Rename(file.Name(), path)
		if err == nil {
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return err
}

func readJSON(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return decodeJSON(data, value)
}

func decodeJSON(data []byte, value any) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("expected collection metadata object")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing collection metadata")
	}
	return nil
}
