package pythonexec

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"research-orchestrator/internal/model"
)

const jobLabel = "org.research-orchestrator.python-job"

var containerID = regexp.MustCompile(`^[0-9a-f]{64}$`)
var imageID = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

type commandRunner interface {
	run(context.Context, int, ...string) ([]byte, []byte, error)
}

type dockerCommand struct{ binary string }

// Docker CLI itself receives only OS variables. It also uses an empty per-job
// --config directory, avoiding inherited registry helpers and proxy settings.
func dockerEnvironment() []string {
	var result []string
	for _, entry := range os.Environ() {
		name, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		switch strings.ToUpper(name) {
		case "PATH", "PATHEXT", "SYSTEMROOT", "WINDIR", "COMSPEC", "SYSTEMDRIVE", "USERPROFILE",
			"APPDATA", "LOCALAPPDATA", "HOME", "HOMEDRIVE", "HOMEPATH", "TEMP", "TMP", "TMPDIR", "LANG", "LC_ALL":
			result = append(result, entry)
		}
	}
	return result
}

type boundedBuffer struct {
	buffer bytes.Buffer
	limit int
}

func (b *boundedBuffer) Write(data []byte) (int, error) {
	remaining := b.limit - b.buffer.Len()
	if len(data) > remaining {
		n, _ := b.buffer.Write(data[:remaining])
		return n, errors.New("Docker command output exceeded limit")
	}
	return b.buffer.Write(data)
}

func (r dockerCommand) run(ctx context.Context, maxOutput int, args ...string) ([]byte, []byte, error) {
	command := exec.CommandContext(ctx, r.binary, args...)
	command.Env = dockerEnvironment()
	command.WaitDelay = 3 * time.Second
	stdout, stderr := &boundedBuffer{limit: maxOutput}, &boundedBuffer{limit: 64 * 1024}
	command.Stdout, command.Stderr = stdout, stderr
	err := command.Run()
	return stdout.buffer.Bytes(), stderr.buffer.Bytes(), err
}

type dockerClient struct {
	runner    commandRunner
	configDir string
	host      string
}

func (d dockerClient) run(ctx context.Context, limit int, args ...string) ([]byte, []byte, error) {
	prefix := []string{"--config", d.configDir, "--host", d.host}
	return d.runner.run(ctx, limit, append(prefix, args...)...)
}

func localDockerHosts() []string {
	if runtime.GOOS == "windows" {
		return []string{"npipe:////./pipe/docker_engine", "npipe:////./pipe/dockerDesktopLinuxEngine"}
	}
	return []string{"unix:///var/run/docker.sock"}
}

func findDocker(ctx context.Context, runner commandRunner, configDir string) (dockerClient, error) {
	for _, host := range localDockerHosts() {
		client := dockerClient{runner, configDir, host}
		check, cancel := context.WithTimeout(ctx, 10*time.Second)
		output, _, err := client.run(check, 256*1024, "info", "--format", "{{json .}}")
		cancel()
		if ctx.Err() != nil {
			return dockerClient{}, ctx.Err()
		}
		var info struct {
			OS string `json:"OSType"`
			MemoryLimit bool `json:"MemoryLimit"`
			SwapLimit bool `json:"SwapLimit"`
			CPUQuota bool `json:"CpuCfsQuota"`
			PIDsLimit bool `json:"PidsLimit"`
		}
		if err == nil && json.Unmarshal(output,&info)==nil && info.OS == "linux" && info.MemoryLimit && info.SwapLimit && info.CPUQuota && info.PIDsLimit {
			return client, nil
		}
	}
	return dockerClient{}, &DependencyError{Reason: "a local Linux Docker daemon with CPU, memory, swap and PID limits is unavailable"}
}

func (d dockerClient) resolveImage(ctx context.Context, reference string) (string, error) {
	var details struct {
		ID      string                 `json:"id"`
		OS      string                 `json:"os"`
		Volumes map[string]any         `json:"volumes"`
	}
	output, _, err := d.run(ctx, 64*1024, "image", "inspect", "--format", `{"id":{{json .Id}},"os":{{json .Os}},"volumes":{{json .Config.Volumes}}}`, reference)
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil {
		return "", &DependencyError{Reason: "approved Docker image is unavailable locally"}
	}
	if json.Unmarshal(output, &details) != nil || !imageID.MatchString(details.ID) || details.OS != "linux" {
		return "", &DependencyError{Reason: "approved image is not an identifiable Linux Docker image"}
	}
	if len(details.Volumes) != 0 {
		return "", &DependencyError{Reason: "approved image declares writable Docker volumes"}
	}
	return details.ID, nil
}

func createArgs(cfg model.PythonConfig, image, name, identity, inputDir string) []string {
	tempMiB := cfg.StorageMiB / 2
	outputMiB := cfg.StorageMiB - tempMiB
	return []string{
		"container", "create", "--name", name, "--label", jobLabel + "=" + identity,
		"--pull", "never", "--network", "none", "--read-only", "--user", "65534:65534",
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges:true", "--no-healthcheck",
		"--pids-limit", strconv.Itoa(cfg.PIDs), "--memory", fmt.Sprintf("%dm", cfg.MemoryMiB),
		"--memory-swap", fmt.Sprintf("%dm", cfg.MemoryMiB), "--cpus", strconv.FormatFloat(cfg.CPUs, 'f', -1, 64),
		"--ipc", "none", "--ulimit", "nofile=256:256", "--ulimit", "core=0:0",
		"--log-driver", "none", "--stop-timeout", "1", "--hostname", "research-python",
		"--workdir", "/output", "--env", "HOME=/tmp", "--env", "TMPDIR=/tmp", "--env", "MPLCONFIGDIR=/tmp",
		"--env", "OMP_NUM_THREADS=1", "--env", "OPENBLAS_NUM_THREADS=1", "--env", "MKL_NUM_THREADS=1",
		"--tmpfs", fmt.Sprintf("/tmp:rw,noexec,nosuid,nodev,size=%dm,mode=1777", tempMiB),
		"--tmpfs", fmt.Sprintf("/output:rw,noexec,nosuid,nodev,size=%dm,mode=1777", outputMiB),
		"--mount", "type=bind,source=" + inputDir + ",target=/input,readonly",
		"--entrypoint", "python3", image, "-I", "-B", "/input/runner.py", strconv.Itoa(cfg.MaxOutputBytes),
	}
}

// cleanup inspects the exact scoped name, then removes only a matching labeled
// immutable container ID. A foreign container is never removed.
func (d dockerClient) cleanup(ctx context.Context, name, identity string) error {
	output, _, err := d.run(ctx, 4096, "container", "ls", "-a", "--no-trunc", "--filter", "name=^/"+name+"$", "--format", "{{.ID}}")
	if err != nil {
		return errors.New("could not reconcile Python container")
	}
	id := strings.TrimSpace(string(output))
	if id == "" {
		return nil
	}
	if !containerID.MatchString(id) {
		return errors.New("Python container reconciliation is ambiguous")
	}
	return d.remove(ctx, id, name, identity)
}

func (d dockerClient) remove(ctx context.Context, id, name, identity string) error {
	if !containerID.MatchString(id) {
		return errors.New("invalid Python container identity")
	}
	var details struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels"`
	}
	output, _, err := d.run(ctx, 64*1024, "container", "inspect", "--format", `{"name":{{json .Name}},"labels":{{json .Config.Labels}}}`, id)
	if err != nil || json.Unmarshal(output, &details) != nil || details.Name != "/"+name || details.Labels[jobLabel] != identity {
		return errors.New("Python container ownership could not be verified")
	}
	if _, _, err := d.run(ctx, 4096, "container", "rm", "-f", id); err != nil {
		return errors.New("could not remove owned Python container")
	}
	return nil
}
