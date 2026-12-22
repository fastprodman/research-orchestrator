package pythonexec

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"research-orchestrator/internal/model"
)

const fakeImage = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const fakeID = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
const orphanID = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

type fakeDocker struct {
	t             *testing.T
	name          string
	identity      string
	create        []string
	removed       []string
	orphan        bool
	foreign       bool
	imageMissing  bool
	imageVolumes  bool
	response      envelope
	start         func(context.Context) error
}

func (f *fakeDocker) run(ctx context.Context, maxOutput int, args ...string) ([]byte, []byte, error) {
	f.t.Helper()
	if len(args) < 5 || args[0] != "--config" || args[2] != "--host" || !slices.Contains(localDockerHosts(), args[3]) {
		f.t.Fatalf("unexpected Docker endpoint or config: %v", args)
	}
	if entries, err := os.ReadDir(args[1]); err != nil || len(entries) != 0 {
		f.t.Fatalf("Docker config is not an empty dedicated directory: %v", err)
	}
	args = args[4:]
	switch args[0] {
	case "info":
		return []byte(`{"OSType":"linux","MemoryLimit":true,"SwapLimit":true,"CpuCfsQuota":true,"PidsLimit":true}`), nil, nil
	case "image":
		if f.imageMissing {
			return nil, nil, errors.New("image absent")
		}
		volumes := `null`
		if f.imageVolumes {
			volumes = `{"/unsafe":{}}`
		}
		return []byte(`{"id":"` + fakeImage + `","os":"linux","volumes":` + volumes + `}`), nil, nil
	case "container":
		switch args[1] {
		case "ls":
			if f.orphan {
				return []byte(orphanID), nil, nil
			}
			return nil, nil, nil
		case "inspect":
			label := f.identity
			if f.foreign {
				label = "other"
			}
			return []byte(`{"name":"/` + f.name + `","labels":{"` + jobLabel + `":"` + label + `"}}`), nil, nil
		case "rm":
			if ctx.Err() != nil || len(args) != 4 || args[2] != "-f" || !containerID.MatchString(args[3]) {
				f.t.Fatalf("unsafe cleanup arguments/context: %v / %v", args, ctx.Err())
			}
			f.removed = append(f.removed, args[3])
			f.orphan = false
			return nil, nil, nil
		case "create":
			f.create = append([]string(nil), args...)
			f.name = argAfter(args, "--name")
			f.identity = strings.TrimPrefix(argAfter(args, "--label"), jobLabel+"=")
			return []byte(fakeID + "\n"), nil, nil
		case "start":
			if f.start != nil {
				if err := f.start(ctx); err != nil {
					return nil, nil, err
				}
			}
			body, _ := json.Marshal(f.response)
			return body, nil, nil
		}
	}
	f.t.Fatalf("unexpected Docker command: %v", args)
	return nil, nil, nil
}

func argAfter(args []string, name string) string {
	index := slices.Index(args, name)
	if index < 0 || index+1 == len(args) {
		return ""
	}
	return args[index+1]
}

func testConfig() model.PythonConfig { return model.PythonConfig{Image: "research:approved"} }

func testEnvelope(code int) envelope {
	return envelope{ExitCode: &code, PythonVersion: "3.12.1", Packages: []packageVersion{{"numpy", "2.1.0"}}, Stdout: base64.StdEncoding.EncodeToString([]byte("experiment output\n")), Files: []responseFile{{"statistics.json", base64.StdEncoding.EncodeToString([]byte(`{"mean":2}`))}}}
}

func testArtifact(t *testing.T, artifacts []model.Artifact, name string) model.Artifact {
	t.Helper()
	for _, artifact := range artifacts {
		if artifact.Name == name {
			return artifact
		}
	}
	t.Fatalf("artifact %q unavailable", name)
	return model.Artifact{}
}

func TestIsolatedDockerArgumentsStagingAndManifest(t *testing.T) {
	root := t.TempDir()
	fake := &fakeDocker{t: t, response: testEnvelope(0)}
	input := model.Artifact{Name: "data", Format: "csv", Content: "x\n1\n2\n3\n", Attempt: 2}
	script := "print('experiment')\n"
	fake.start = func(context.Context) error {
		mount := argAfter(fake.create, "--mount")
		path := strings.TrimSuffix(strings.TrimPrefix(mount, "type=bind,source="), ",target=/input,readonly")
		if filepath.Dir(path) == root || filepath.Base(path) != "input" {
			t.Fatalf("mount is not dedicated input directory: %s", mount)
		}
		data, err := os.ReadFile(filepath.Join(path, "source", "data.csv"))
		if err != nil || string(data) != input.Content {
			t.Fatalf("input was not staged: %v", err)
		}
		data, err = os.ReadFile(filepath.Join(path, "script.py"))
		if err != nil || string(data) != script {
			t.Fatal("script was not staged")
		}
		if _, err := os.Stat(filepath.Join(path, "docker-config")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("Docker config mounted into container")
		}
		return nil
	}
	artifacts, err := execute(context.Background(), testConfig(), script, map[string]model.Artifact{"source/data": input}, "project/task", root, fake)
	if err != nil {
		t.Fatal(err)
	}
	for flag, value := range map[string]string{
		"--pull": "never", "--network": "none", "--user": "65534:65534", "--cap-drop": "ALL", "--security-opt": "no-new-privileges:true", "--pids-limit": "64", "--memory": "512m", "--memory-swap": "512m", "--cpus": "1", "--ipc": "none", "--log-driver": "none", "--entrypoint": "python3",
	} {
		if actual := argAfter(fake.create, flag); actual != value {
			t.Errorf("%s=%q, want %q", flag, actual, value)
		}
	}
	if !slices.Contains(fake.create, "--read-only") || !slices.Contains(fake.create, fakeImage) || !slices.Contains(fake.create, "/tmp:rw,noexec,nosuid,nodev,size=32m,mode=1777") || !slices.Contains(fake.create, "/output:rw,noexec,nosuid,nodev,size=32m,mode=1777") || slices.Contains(fake.create, "--privileged") || slices.Contains(fake.create, "--volume") {
		t.Fatalf("isolation args missing or unsafe: %v", fake.create)
	}
	if !slices.Equal(fake.removed, []string{fakeID}) {
		t.Fatal("owned container was not cleaned by ID")
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatal("staged inputs were not automatically removed")
	}
	var record manifest
	if err := json.Unmarshal([]byte(testArtifact(t, artifacts, "manifest").Content), &record); err != nil {
		t.Fatal(err)
	}
	if record.Status != "success" || record.Program != script || record.ImageID != fakeImage || len(record.Inputs) != 1 || record.Inputs[0].Name != "source/data" || record.Inputs[0].SHA256 != hash([]byte(input.Content)) || record.Inputs[0].Attempt != 2 || testArtifact(t, artifacts, "output-statistics").Content != `{"mean":2}` {
		t.Fatalf("invalid reproducibility evidence: %+v", record)
	}
}

func TestOrphanOwnershipAndCancellation(t *testing.T) {
	root := t.TempDir()
	job := "project/task"
	identity := hash([]byte(root + "\x00" + job))
	name := "research-python-" + identity[:32]
	for _, foreign := range []bool{false, true} {
		fake := &fakeDocker{t: t, name: name, identity: identity, orphan: true, foreign: foreign, response: testEnvelope(0)}
		_, err := execute(context.Background(), testConfig(), "print(1)", nil, job, root, fake)
		if foreign {
			if err == nil || len(fake.removed) != 0 || len(fake.create) != 0 {
				t.Fatal("foreign container was removed or execution proceeded")
			}
		} else if err != nil || !slices.Equal(fake.removed, []string{orphanID, fakeID}) {
			t.Fatalf("orphan reconciliation failed: %v / %v", err, fake.removed)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	fake := &fakeDocker{t: t, start: func(ctx context.Context) error {
		cancel()
		<-ctx.Done()
		return ctx.Err()
	}}
	artifacts, err := execute(ctx, testConfig(), "import time; time.sleep(60)", nil, job, root, fake)
	if !errors.Is(err, context.Canceled) || !slices.Equal(fake.removed, []string{fakeID}) || !strings.Contains(testArtifact(t, artifacts, "manifest").Content, `"status": "cancelled"`) {
		t.Fatalf("cancellation did not safely remove the owned container: %v / %v", err, fake.removed)
	}
}

func TestFailureRetainsSafeArtifactsAndDependencyErrors(t *testing.T) {
	fake := &fakeDocker{t: t, response: testEnvelope(3)}
	artifacts, err := execute(context.Background(), testConfig(), "raise RuntimeError('failed')", nil, "job", t.TempDir(), fake)
	var execution *ExecutionError
	if !errors.As(err, &execution) || execution.ExitCode != 3 || !strings.Contains(testArtifact(t, artifacts, "manifest").Content, `"status": "failed"`) || testArtifact(t, artifacts, "stdout").Content == "" {
		t.Fatalf("script failure evidence missing: %v", err)
	}
	for _, condition := range []string{"missing", "volumes"} {
		fake := &fakeDocker{t: t, imageMissing: condition == "missing", imageVolumes: condition == "volumes"}
		_, err := execute(context.Background(), testConfig(), "print(1)", nil, "job", t.TempDir(), fake)
		var dependency *DependencyError
		if !errors.As(err, &dependency) || len(fake.create) != 0 {
			t.Fatalf("unsafe/unavailable image not classified: %v", err)
		}
	}
}

func TestCollectorRejectsInvalidOutputsAndTransport(t *testing.T) {
	for _, file := range []responseFile{
		{"../escape.txt", "YQ=="}, {"a/b.txt", "YQ=="}, {"evil.exe", "YQ=="}, {"a.json", "YQ=="}, {"a.png", "YQ=="}, {"oversize.txt", base64.StdEncoding.EncodeToString([]byte("too many bytes"))},
	} {
		response := testEnvelope(0)
		response.Files = []responseFile{file}
		data, _ := json.Marshal(response)
		artifacts, _, err := decodeEnvelope(data, 4)
		if err == nil || hasArtifact(artifacts, "output-a") {
			t.Fatalf("unsafe output accepted: %+v", file)
		}
	}
	response := testEnvelope(0)
	response.Files = []responseFile{{"plot.png", base64.StdEncoding.EncodeToString([]byte("\x89PNG\r\n\x1a\ncontent"))}}
	data, _ := json.Marshal(response)
	artifacts, _, err := decodeEnvelope(data, 128)
	if err != nil || testArtifact(t, artifacts, "output-plot").Encoding != "base64" {
		t.Fatalf("binary result not preserved: %v", err)
	}
	buffer := &boundedBuffer{limit: 4}
	if n, err := buffer.Write([]byte("123456")); n != 4 || err == nil || buffer.buffer.String() != "1234" {
		t.Fatal("transport limit not enforced")
	}
}

func TestDockerPythonLive(t *testing.T) {
	image := os.Getenv("RESEARCH_DOCKER_IMAGE")
	if image == "" {
		t.Skip("RESEARCH_DOCKER_IMAGE not configured")
	}
	root := t.TempDir()
	cfg := model.PythonConfig{Image: image, MemoryMiB: 1024, TimeoutSeconds: 30}
	t.Setenv("RESEARCH_PYTHON_HOST_SECRET", "not-for-the-container")
	input := model.Artifact{Name: "data", Format: "csv", Content: "x\n1\n2\n3\n"}
	script := `import json, os, socket
from pathlib import Path
import numpy as np
import pandas as pd
import scipy.stats
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
assert os.geteuid() != 0
assert 'RESEARCH_PYTHON_HOST_SECRET' not in os.environ
assert not Path('/var/run/docker.sock').exists()
p = Path('/input/source/data.csv')
x = pd.read_csv(p)['x'].to_numpy()
try:
    p.write_text('modified')
    raise AssertionError('input was writable')
except OSError:
    pass
try:
    s = socket.create_connection(('1.1.1.1',443),timeout=1)
    s.close()
    raise AssertionError('network was available')
except OSError:
    pass
Path('/output/statistics.json').write_text(json.dumps({'mean':float(np.mean(x)),'variance':float(np.var(x,ddof=1))}))
plt.plot(x); plt.savefig('/output/plot.png')
print('scientific computation completed')
`
	artifacts, err := Execute(context.Background(), cfg, script, map[string]model.Artifact{"source/data": input}, "live-science", root)
	if err != nil {
		if hasArtifact(artifacts, "stderr") {
			t.Log(testArtifact(t, artifacts, "stderr").Content)
		}
		t.Fatal(err)
	}
	var stats map[string]float64
	if err := json.Unmarshal([]byte(testArtifact(t, artifacts, "output-statistics").Content), &stats); err != nil || stats["mean"] != 2 || stats["variance"] != 1 || testArtifact(t, artifacts, "output-plot").Encoding != "base64" {
		t.Fatalf("unexpected scientific output: %+v / %v", stats, err)
	}
	if !strings.Contains(testArtifact(t, artifacts, "dependencies").Content, `"numpy"`) {
		t.Fatal("dependency provenance not captured")
	}
	failed, err := Execute(context.Background(), cfg, "print('before failure')\nraise RuntimeError('intentional')", nil, "live-failure", root)
	var failure *ExecutionError
	if !errors.As(err, &failure) || !strings.Contains(testArtifact(t, failed, "stderr").Content, "intentional") {
		t.Fatalf("failure logs unavailable: %v", err)
	}
	unsafe, err := Execute(context.Background(), cfg, "import os\nos.symlink('/input/script.py','/output/leak.txt')", nil, "live-unsafe", root)
	if !errors.As(err, &failure) || hasArtifact(unsafe, "output-leak") {
		t.Fatalf("symlink output was accepted: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	_, err = Execute(ctx, cfg, "import time\ntime.sleep(60)", nil, "live-cancel", root)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("live cancellation failed: %v", err)
	}
}
