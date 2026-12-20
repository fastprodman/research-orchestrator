package model

import (
	"math"
	"strings"
	"testing"
)

func TestValidID(t *testing.T) {
	tests := map[string]bool{
		"a": true, "0": true, "a-1_b": true, strings.Repeat("x", 64): true,
		"": false, "-start": false, "_start": false, "Capital": false,
		"a/b": false, `a\b`: false, "..": false, "../outside": false,
		"a:b": false, "a.": false, "a ": false, "con": false, "nul": false,
		"aux": false, "prn": false, "com1": false, "lpt9": false,
		strings.Repeat("x", 65): false,
	}
	for id, want := range tests {
		t.Run(id, func(t *testing.T) {
			if got := ValidID(id); got != want {
				t.Errorf("ValidID(%q) = %t, want %t", id, got, want)
			}
		})
	}
}

func validConfig() Config {
	return Config{
		Objective: "Investigate an engineering question",
		Roles: map[string]Role{
			"planner":  {Model: "example-model", Effort: "medium"},
			"reviewer": {Model: "example-model"},
		},
		Planner: "planner", Reviewer: "reviewer", WebSearch: "cached",
		Limits: Limits{
			MaxTasks: 5, MaxTurns: 8, MaxConcurrent: 2,
			MaxUsagePercent: 70, TaskTimeoutSeconds: 60,
		},
	}
}

func TestConfigValidate(t *testing.T) {
	if err := validConfig().Validate(); err != nil {
		t.Fatalf("valid configuration rejected: %v", err)
	}
	tests := map[string]func(*Config){
		"blank objective":    func(c *Config) { c.Objective = " \t" },
		"missing planner":    func(c *Config) { c.Planner = "unknown" },
		"missing reviewer":   func(c *Config) { c.Reviewer = "unknown" },
		"no roles":           func(c *Config) { c.Roles = nil },
		"invalid role id":    func(c *Config) { c.Roles["../unsafe"] = Role{Model: "example-model"} },
		"missing model":      func(c *Config) { c.Roles["planner"] = Role{Model: " "} },
		"invalid effort":     func(c *Config) { c.Roles["planner"] = Role{Model: "example-model", Effort: "maximum"} },
		"invalid web search": func(c *Config) { c.WebSearch = "anything" },
		"zero tasks":         func(c *Config) { c.Limits.MaxTasks = 0 },
		"negative turns":     func(c *Config) { c.Limits.MaxTurns = -1 },
		"zero concurrency":   func(c *Config) { c.Limits.MaxConcurrent = 0 },
		"high concurrency":   func(c *Config) { c.Limits.MaxConcurrent = 65 },
		"zero timeout":       func(c *Config) { c.Limits.TaskTimeoutSeconds = 0 },
		"high timeout":       func(c *Config) { c.Limits.TaskTimeoutSeconds = 86401 },
		"zero quota":         func(c *Config) { c.Limits.MaxUsagePercent = 0 },
		"high quota":         func(c *Config) { c.Limits.MaxUsagePercent = 101 },
		"NaN quota":          func(c *Config) { c.Limits.MaxUsagePercent = math.NaN() },
		"infinite quota":     func(c *Config) { c.Limits.MaxUsagePercent = math.Inf(1) },
	}
	for name, modify := range tests {
		t.Run(name, func(t *testing.T) {
			c := validConfig()
			modify(&c)
			if err := c.Validate(); err == nil {
				t.Error("invalid configuration accepted")
			}
		})
	}
}

func TestConfigValidLimitBoundaries(t *testing.T) {
	c := validConfig()
	c.Limits = Limits{
		MaxTasks: 1, MaxTurns: 1, MaxConcurrent: 64,
		MaxUsagePercent: 100, TaskTimeoutSeconds: 86400,
	}
	for _, webSearch := range []string{"", "disabled", "cached", "live"} {
		c.WebSearch = webSearch
		if err := c.Validate(); err != nil {
			t.Errorf("configuration with web search %q rejected: %v", webSearch, err)
		}
	}
}
