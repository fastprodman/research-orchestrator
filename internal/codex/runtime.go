package codex

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"research-orchestrator/internal/model"
)

type Runtime struct {
	client          *client
	accountMu       sync.Mutex
	accountIdentity string
}

// FindBinary supports an explicit path, PATH, and a desktop installation.
func FindBinary(explicit string) (string, error) {
	if explicit != "" {
		return exec.LookPath(explicit)
	}
	if path, err := exec.LookPath("codex"); err == nil {
		return path, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	matches, err := filepath.Glob(filepath.Join(home, ".codex", "packages", "app-server-daemon", "releases", "*", "bin", "codex.exe"))
	if err != nil {
		return "", err
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	return "", errors.New("Codex executable not found or multiple desktop versions installed; specify --codex")
}

var disabledFeatures = []string{
	"apps", "plugins", "remote_plugin", "hooks", "multi_agent", "goals",
	"memories", "fast_mode", "ultrafast_mode", "shell_tool", "view_image",
	"skill_mcp_dependency_install", "browser_use", "computer_use", "image_generation",
	"in_app_browser", "browser_use_external", "shell_snapshot", "tool_suggest",
	"sleep_tool", "external_agent_memory_import",
}

func launchArgs() []string {
	args := []string{"--strict-config",
		"-c", `forced_login_method="chatgpt"`,
		"-c", `model_provider="openai"`,
		"-c", `chatgpt_base_url="https://chatgpt.com/backend-api/"`,
		"-c", `notify=[]`,
		"-c", `project_doc_max_bytes=0`,
		"-c", `project_doc_fallback_filenames=[]`,
		"-c", `agents.enabled=false`,
		"-c", `allow_login_shell=false`,
		"-c", `shell_environment_policy.inherit="none"`,
		"-c", `approval_policy="never"`,
		"-c", `sandbox_mode="read-only"`,
	}
	for _, feature := range disabledFeatures {
		args = append(args, "-c", "features."+feature+"=false")
	}
	return append(args, "app-server", "--listen", "stdio://")
}

// Keep operating-system and Codex-home discovery variables. Credential-bearing
// API, integration and session overrides are not inherited.
func childEnvironment() []string {
	var env []string
	for _, entry := range os.Environ() {
		name, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		switch strings.ToUpper(name) {
		case "PATH", "PATHEXT", "SYSTEMROOT", "WINDIR", "COMSPEC", "SYSTEMDRIVE",
			"USERPROFILE", "APPDATA", "LOCALAPPDATA", "HOMEDRIVE", "HOMEPATH", "HOME",
			"USER", "USERNAME", "LOGNAME", "TEMP", "TMP", "TMPDIR", "LANG", "LC_ALL",
			"XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_RUNTIME_DIR", "CODEX_HOME":
			env = append(env, entry)
		}
	}
	return env
}

func Open(ctx context.Context, binary, cwd string) (*Runtime, error) {
	args := launchArgs()
	r, err := openClient(ctx, binary, cwd, args)
	var inherited *inheritedMCP
	if !errors.As(err, &inherited) {
		return r, err
	}
	// Maps from user configuration merge with CLI overrides. Discover only
	// server names, then explicitly disable each entry on a fresh process.
	for _, name := range inherited.names {
		if !regexp.MustCompile(`^[A-Za-z0-9_-]+$`).MatchString(name) {
			return nil, errors.New("inherited MCP server name cannot be safely overridden")
		}
		args = append([]string{"-c", "mcp_servers." + name + ".enabled=false"}, args...)
	}
	return openClient(ctx, binary, cwd, args)
}

func openClient(ctx context.Context, binary, cwd string, args []string) (*Runtime, error) {
	client, err := startClient(ctx, binary, cwd, args, childEnvironment())
	if err != nil {
		return nil, err
	}
	r := &Runtime{client: client}
	ready := false
	defer func() {
		if !ready {
			_ = r.Close()
		}
	}()
	initCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := client.call(initCtx, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "research-orchestrator", "version": "0.1.0", "title": "Research Orchestrator"},
		"capabilities": nil,
	}, nil); err != nil {
		return nil, fmt.Errorf("initialize: %w", err)
	}
	if err := client.write(map[string]any{"method": "initialized"}); err != nil {
		return nil, err
	}
	if err := r.checkConfig(initCtx, cwd); err != nil {
		return nil, err
	}
	if err := r.checkAccount(initCtx); err != nil {
		return nil, err
	}
	ready = true
	return r, nil
}

func (r *Runtime) Close() error { return r.client.close() }

type inheritedMCP struct {
	names []string
}

func (e *inheritedMCP) Error() string {
	return fmt.Sprintf("inherited MCP servers enabled: %s", strings.Join(e.names, ", "))
}

func (r *Runtime) checkConfig(ctx context.Context, cwd string) error {
	var response struct {
		Config struct {
			MCP map[string]struct {
				Enabled *bool `json:"enabled"`
			} `json:"mcp_servers"`
			Features           map[string]bool `json:"features"`
			Provider           string          `json:"model_provider"`
			OpenAIBaseURL      *string         `json:"openai_base_url"`
			ProjectDocMaxBytes *int            `json:"project_doc_max_bytes"`
		} `json:"config"`
	}
	if err := r.client.call(ctx, "config/read", map[string]any{"cwd": cwd, "includeLayers": false}, &response); err != nil {
		return fmt.Errorf("check effective configuration: %w", err)
	}
	if response.Config.Provider != "openai" {
		return errors.New("effective Codex model provider is not OpenAI")
	}
	if response.Config.OpenAIBaseURL != nil && *response.Config.OpenAIBaseURL != "" {
		return errors.New("an OpenAI API base URL override is configured; remove it from the Codex runtime configuration to use ChatGPT subscription routing")
	}
	if response.Config.ProjectDocMaxBytes != nil && *response.Config.ProjectDocMaxBytes != 0 {
		return errors.New("inherited project instruction discovery is enabled")
	}
	var enabled []string
	for name, server := range response.Config.MCP {
		if server.Enabled == nil || *server.Enabled {
			enabled = append(enabled, name)
		}
	}
	if len(enabled) != 0 {
		sort.Strings(enabled)
		return &inheritedMCP{names: enabled}
	}
	for _, name := range disabledFeatures {
		if response.Config.Features[name] {
			return fmt.Errorf("effective Codex feature %q is enabled", name)
		}
	}
	return nil
}

func (r *Runtime) checkAccount(ctx context.Context) error {
	_, err := r.readAccount(ctx)
	return err
}

func (r *Runtime) readAccount(ctx context.Context) (string, error) {
	var response struct {
		Account *struct {
			Type          string  `json:"type"`
			Email         *string `json:"email"`
			WorkspaceName *string `json:"workspaceName"`
		} `json:"account"`
		UserID *string `json:"userId"`
	}
	if err := r.client.call(ctx, "account/read", map[string]bool{"refreshToken": false}, &response); err != nil {
		return "", fmt.Errorf("check authentication: %w", err)
	}
	if response.Account == nil || response.Account.Type != "chatgpt" {
		return "", errors.New("a signed-in ChatGPT subscription account is required")
	}
	identity := chatGPTIdentity(response.UserID, response.Account.Email, response.Account.WorkspaceName)
	r.accountMu.Lock()
	defer r.accountMu.Unlock()
	if r.accountIdentity != "" && identity != r.accountIdentity {
		return "", errors.New("ChatGPT account or workspace identity changed")
	}
	if identity != "" {
		r.accountIdentity = identity
	}
	return identity, nil
}

type limitWindow struct {
	UsedPercent     *float64 `json:"usedPercent"`
	ResetsAt        *int64   `json:"resetsAt"`
	DurationMinutes *int     `json:"windowDurationMins"`
}

type credits struct {
	HasCredits bool    `json:"hasCredits"`
	Unlimited  bool    `json:"unlimited"`
	Balance    *string `json:"balance"`
}

type snapshot struct {
	LimitID     string       `json:"limitId"`
	Primary     *limitWindow `json:"primary"`
	Secondary   *limitWindow `json:"secondary"`
	Credits     *credits     `json:"credits"`
	SpendLimit  *bool        `json:"spendControlReached"`
	ReachedType *string      `json:"rateLimitReachedType"`
}

type rateLimits struct {
	OrdinaryAllowed *bool               `json:"ordinaryUsageAllowed"`
	AccountID       *string             `json:"accountId"`
	RateLimits      snapshot            `json:"rateLimits"`
	ByID            map[string]snapshot `json:"rateLimitsByLimitId"`
}

func (r *Runtime) Usage(ctx context.Context) (model.Usage, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	identity, err := r.readAccount(ctx)
	if err != nil {
		return model.Usage{}, err
	}
	var response rateLimits
	if err := r.client.call(ctx, "account/rateLimits/read", map[string]bool{"supportsLunaReserve": false, "excludeResetCreditDetails": true}, &response); err != nil {
		return model.Usage{}, fmt.Errorf("read subscription quota: %w", err)
	}
	usage, err := normalizeUsage(response)
	if err != nil {
		return model.Usage{}, err
	}
	short, weekly := false, false
	for _, window := range usage.Windows {
		if strings.HasPrefix(window.Name, "codex/") {
			short = short || window.DurationMinutes == 300
			weekly = weekly || window.DurationMinutes == 10080
		}
	}
	if !short || !weekly {
		return model.Usage{}, errors.New("missing account-wide Codex quota windows")
	}
	if usage.AccountID == "" {
		usage.AccountID = identity
	}
	if usage.AccountID == "" {
		return model.Usage{}, errors.New("subscription usage account identity unavailable")
	}
	return usage, nil
}

func fingerprint(kind, value string) string {
	if strings.TrimSpace(value) == "" {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(kind+"\x00"+value)))
}

func chatGPTIdentity(userID, email, workspace *string) string {
	var workspaceName string
	if workspace != nil {
		workspaceName = strings.TrimSpace(*workspace)
	}
	if userID != nil && strings.TrimSpace(*userID) != "" {
		return fingerprint("chatgpt-user", strings.TrimSpace(*userID)+"\x00"+workspaceName)
	}
	if email != nil && strings.TrimSpace(*email) != "" {
		return fingerprint("chatgpt-email", strings.ToLower(strings.TrimSpace(*email))+"\x00"+workspaceName)
	}
	return ""
}

func normalizeUsage(response rateLimits) (model.Usage, error) {
	usage := model.Usage{Allowed: response.OrdinaryAllowed != nil && *response.OrdinaryAllowed}
	if response.AccountID != nil {
		usage.AccountID = fingerprint("codex-account", strings.TrimSpace(*response.AccountID))
	}
	if response.RateLimits.LimitID == "" {
		response.RateLimits.LimitID = "legacy"
	}
	snapshots := []snapshot{response.RateLimits}
	keys := make([]string, 0, len(response.ByID))
	for key := range response.ByID {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		entry := response.ByID[key]
		if entry.LimitID == "" {
			entry.LimitID = key
		} else if entry.LimitID != key {
			return model.Usage{}, errors.New("subscription quota identifiers conflict")
		}
		snapshots = append(snapshots, entry)
	}
	seen := make(map[string]bool)
	for _, entry := range snapshots {
		if entry.SpendLimit != nil && *entry.SpendLimit || entry.ReachedType != nil {
			usage.Allowed = false
		}
		if credit := entry.Credits; credit != nil {
			if credit.HasCredits || credit.Unlimited {
				usage.Allowed = false
			}
			if credit.Balance != nil {
				balance, err := strconv.ParseFloat(*credit.Balance, 64)
				if err != nil || math.IsNaN(balance) || math.IsInf(balance, 0) || balance != 0 {
					usage.Allowed = false
				}
			}
		}
		for i, window := range []*limitWindow{entry.Primary, entry.Secondary} {
			if window == nil {
				continue
			}
			if window.UsedPercent == nil || window.ResetsAt == nil || window.DurationMinutes == nil || *window.DurationMinutes <= 0 || *window.UsedPercent < 0 || *window.UsedPercent > 100 ||
				math.IsNaN(*window.UsedPercent) || math.IsInf(*window.UsedPercent, 0) {
				return model.Usage{}, errors.New("subscription quota window is incomplete")
			}
			name := fmt.Sprintf("%s/%d", entry.LimitID, i)
			if seen[name] {
				// Process duplicates conservatively: highest usage and earliest reset.
				for j := range usage.Windows {
					if usage.Windows[j].Name == name {
						if usage.Windows[j].DurationMinutes != *window.DurationMinutes {
							return model.Usage{}, errors.New("subscription quota window duration conflicts")
						}
						if *window.UsedPercent > usage.Windows[j].UsedPercent {
							usage.Windows[j].UsedPercent = *window.UsedPercent
						}
						reset := time.Unix(*window.ResetsAt, 0)
						// Weekly reset identity is part of the durable daily ledger.
						// Conflicting duplicates cannot be reconciled reliably.
						if *window.DurationMinutes == 7*24*60 && !reset.Equal(usage.Windows[j].ResetsAt) {
							return model.Usage{}, errors.New("subscription weekly quota reset conflicts")
						}
						if reset.Before(usage.Windows[j].ResetsAt) {
							usage.Windows[j].ResetsAt = reset
						}
					}
				}
				continue
			}
			seen[name] = true
			usage.Windows = append(usage.Windows, model.Window{Name: name, UsedPercent: *window.UsedPercent, DurationMinutes: *window.DurationMinutes,
				ResetsAt: time.Unix(*window.ResetsAt, 0)})
		}
	}
	if len(usage.Windows) == 0 {
		usage.Allowed = false
	}
	return usage, nil
}
