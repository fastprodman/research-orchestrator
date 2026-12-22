package model

import (
	"errors"
	"math"
	"regexp"
	"strings"
	"unicode/utf8"
)

const MaxPythonScriptBytes = 256 * 1024

// PythonConfig selects an operator-approved, already-present Linux image and
// limits one isolated computation. Zero-valued limits use the defaults.
type PythonConfig struct {
	Image          string  `json:"image"`
	CPUs           float64 `json:"cpus,omitempty"`
	MemoryMiB      int     `json:"memory_mib,omitempty"`
	StorageMiB     int     `json:"storage_mib,omitempty"`
	TimeoutSeconds int     `json:"timeout_seconds,omitempty"`
	PIDs           int     `json:"pids,omitempty"`
	MaxOutputBytes int     `json:"max_output_bytes,omitempty"`
}

func (c PythonConfig) WithDefaults() PythonConfig {
	if c.CPUs == 0 {
		c.CPUs = 1
	}
	if c.MemoryMiB == 0 {
		c.MemoryMiB = 512
	}
	if c.StorageMiB == 0 {
		c.StorageMiB = 64
	}
	if c.TimeoutSeconds == 0 {
		c.TimeoutSeconds = 120
	}
	if c.PIDs == 0 {
		c.PIDs = 64
	}
	if c.MaxOutputBytes == 0 {
		c.MaxOutputBytes = 8 * 1024 * 1024
	}
	return c
}

var imageReference = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,255}$`)

func (c PythonConfig) Validate() error {
	if !imageReference.MatchString(c.Image) {
		return errors.New("Python requires an approved local Docker image reference")
	}
	// Avoid implicit latest: references must specify an explicit tag or digest.
	last := c.Image[strings.LastIndex(c.Image, "/")+1:]
	if !strings.Contains(last, ":") || strings.HasSuffix(last, ":") {
		return errors.New("Python image requires an explicit tag or digest")
	}
	c = c.WithDefaults()
	if math.IsNaN(c.CPUs) || math.IsInf(c.CPUs, 0) || c.CPUs < 0.1 || c.CPUs > 32 ||
		c.MemoryMiB < 64 || c.MemoryMiB > 32768 || c.StorageMiB < 2 || c.StorageMiB > 4096 ||
		c.TimeoutSeconds < 1 || c.TimeoutSeconds > 3600 || c.PIDs < 8 || c.PIDs > 1024 ||
		c.MaxOutputBytes < 1 || c.MaxOutputBytes > 64*1024*1024 || c.MaxOutputBytes > (c.StorageMiB-c.StorageMiB/2)*1024*1024 {
		return errors.New("Python limits outside supported bounds or output exceeds its tmpfs allocation")
	}
	return nil
}

func ValidatePythonScript(script string) error {
	if strings.TrimSpace(script) == "" || len(script) > MaxPythonScriptBytes || !utf8.ValidString(script) || strings.ContainsRune(script, '\x00') {
		return errors.New("Python script must be nonempty UTF-8 within 256 KiB")
	}
	return nil
}
