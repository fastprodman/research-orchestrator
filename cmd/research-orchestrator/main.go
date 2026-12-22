package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"research-orchestrator/internal/codex"
	"research-orchestrator/internal/collection"
	"research-orchestrator/internal/credential"
	"research-orchestrator/internal/engine"
	"research-orchestrator/internal/model"
	"research-orchestrator/internal/quota"
	"research-orchestrator/internal/store"
)

func main() {
	if err := execute(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func execute(args []string, out io.Writer) error {
	global := flag.NewFlagSet("research-orchestrator", flag.ContinueOnError)
	global.SetOutput(out)
	data := global.String("data", "data", "research data directory (use one for all projects)")
	binary := global.String("codex", "", "Codex executable path")
	global.Usage = func() {
		fmt.Fprintln(out, "Usage: research-orchestrator [--data DIR] [--codex PATH] COMMAND")
		fmt.Fprintln(out, `Commands:
  create PROJECT CONFIG.json        create a project from its configuration
  configure PROJECT CONFIG.json     update a project while scheduler is stopped
  status [PROJECT]                  show projects, tasks and blockers
  results PROJECT                   show research artifacts directory
  usage                             read current subscription allocation and budget
  policy [POLICY.json]              show or set account limits
  provision PROJECT SOURCE          store a bearer token from stdin with Windows DPAPI
  collect [--watch]                 acquire configured scheduled sources without model turns
  collections                       show collection snapshots and checkpoints
  file PROJECT TASK PATH            provide a CSV, JSON or Markdown data file
  run [--concurrency N] [--poll DURATION] [--once] --confirm-auto-reload-disabled
                                    execute eligible work across all projects
  pause PROJECT                     stop new work for a project
  resume PROJECT                    resume a paused project
  answer PROJECT TASK INPUT_FILE    submit non-secret research information
  credential PROJECT TASK available|unavailable
                                    report external credential configuration status
  permission PROJECT TASK allow|deny
                                    respond to an operator permission request
  retry PROJECT TASK                reconcile/retry a blocked execution
  restart PROJECT TASK              explicitly abandon a blocked attempt and start a new one`)
		global.PrintDefaults()
	}
	if err := global.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	args = global.Args()
	if len(args) == 0 {
		global.Usage()
		return nil
	}
	storage, err := store.Open(*data)
	if err != nil {
		return err
	}
	command, args := args[0], args[1:]
	switch command {
	case "collect":
		flags := flag.NewFlagSet("collect", flag.ContinueOnError)
		flags.SetOutput(out)
		watch := flags.Bool("watch", false, "continue collecting at configured intervals")
		if err := flags.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil
			}
			return err
		}
		if flags.NArg() != 0 {
			return errors.New("collect accepts only --watch")
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()
		vault := credential.Vault{Root: *data}
		err := collection.Run(ctx, *data, storage.ListConfigStates, vault.Read, *watch, out)
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return nil
		}
		return err
	case "collections":
		if len(args) != 0 {
			return errors.New("collections accepts no arguments")
		}
		status, err := collection.Status(*data)
		if err != nil {
			return err
		}
		return printJSON(out, status)
	case "policy":
		if len(args) > 1 {
			return errors.New("policy accepts at most one JSON file")
		}
		if len(args) == 1 {
			lock, err := storage.Lock()
			if err != nil {
				return err
			}
			defer lock.Close()
			f, err := os.Open(args[0])
			if err != nil {
				return err
			}
			defer f.Close()
			p := quota.DefaultPolicy()
			dec := json.NewDecoder(f)
			dec.DisallowUnknownFields()
			if err := dec.Decode(&p); err != nil {
				return err
			}
			if dec.Decode(new(any)) != io.EOF {
				return errors.New("expected one policy object")
			}
			if err := storage.SetPolicy(p); err != nil {
				return err
			}
		}
		p, err := storage.Policy()
		if err != nil {
			return err
		}
		return printJSON(out, p)
	case "provision":
		if len(args) != 2 {
			return errors.New("provision requires PROJECT SOURCE and a token via stdin")
		}
		p, err := storage.Read(args[0])
		if err != nil {
			return err
		}
		src, ok := p.Config.Tools.Sources[args[1]]
		if !ok || src.CredentialEnv == "" {
			return errors.New("unknown or unauthenticated source")
		}
		info, err := os.Stdin.Stat()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeCharDevice != 0 {
			return errors.New("pipe the token from a secret manager to avoid console echo")
		}
		raw, err := io.ReadAll(io.LimitReader(os.Stdin, 8195))
		if err != nil {
			return err
		}
		if len(raw) >= 8195 {
			return errors.New("credential exceeds size limit")
		}
		vault := credential.Vault{Root: *data}
		if err := vault.Save(p.ID, args[1], src, strings.TrimRight(string(raw), "\r\n")); err != nil {
			return err
		}
		fmt.Fprintln(out, "Credential provisioned for", args[1])
		return nil
	case "create", "configure":
		if len(args) != 2 {
			return fmt.Errorf("%s requires PROJECT CONFIG.json", command)
		}
		cfg, err := readConfig(args[1])
		if err != nil {
			return err
		}
		lock, err := storage.Lock()
		if err != nil {
			return err
		}
		defer lock.Close()
		if command == "create" {
			if err := storage.Create(args[0], cfg); err != nil {
				return err
			}
			fmt.Fprintln(out, "Created", args[0])
		} else {
			state, err := storage.Read(args[0])
			if err != nil {
				return err
			}
			for _, task := range state.Tasks {
				if _, exists := cfg.Roles[task.Role]; !exists {
					return fmt.Errorf("configuration removes role %q used by task %q", task.Role, task.ID)
				}
			}
			if cfg.Limits.MaxTasks < len(state.Tasks) || cfg.Limits.MaxTurns < state.Turns {
				return errors.New("configuration limits cannot be below persisted consumption")
			}
			for i := range state.Tasks {
				task := &state.Tasks[i]
				if task.Tool != nil && !task.ToolDone && task.Tool.Source != "" && !reflect.DeepEqual(cfg.Tools.Sources[task.Tool.Source], state.Config.Tools.Sources[task.Tool.Source]) {
					return errors.New("cannot change source configuration while a task depends on access to that source")
				}
			}
			state.Config = cfg
			if state.Status == "limit" && cfg.Limits.MaxTasks > len(state.Tasks) && cfg.Limits.MaxTurns > state.Turns {
				state.Status, state.Reason = "ready", ""
			}
			if err := storage.Save(state); err != nil {
				return err
			}
			fmt.Fprintln(out, "Configured", args[0])
		}
		return nil
	case "status":
		if len(args) > 1 {
			return errors.New("status accepts at most one project ID")
		}
		if len(args) == 1 {
			state, err := storage.Read(args[0])
			if err != nil {
				return err
			}
			return printJSON(out, state)
		}
		states, err := storage.List()
		if err != nil {
			return err
		}
		ledger, err := storage.LoadLedger()
		if err != nil {
			return err
		}
		policy, err := storage.Policy()
		if err != nil {
			return err
		}
		status := ledger.Evaluate(time.Now(), policy, 64)
		fmt.Fprintf(out, "Account %s (%s) daily %.2f / %.2f weekly points, %.2f remaining; short limit %.2f%%, weekly limit %.2f%%\n", ledger.Day, policy.Timezone, status.Spent, policy.DailyPercent, status.Remaining, policy.ShortPercent, policy.WeeklyPercent)
		fmt.Fprintf(out, "Last quota observation %s, quota-based concurrency capacity %d\n", ledger.ObservedAt.Format(time.RFC3339), status.Capacity)
		if status.Reason != "" {
			fmt.Fprintln(out, "Quota:", status.Reason)
		}
		if !status.ResumeAt.IsZero() {
			fmt.Fprintln(out, "Earliest estimated resumption", status.ResumeAt.Format(time.RFC3339))
		}
		for _, w := range ledger.Usage.Windows {
			fmt.Fprintf(out, "  %s (%d minutes) %.2f%% used, resets %s\n", w.Name, w.DurationMinutes, w.UsedPercent, w.ResetsAt.Format(time.RFC3339))
		}
		for _, state := range states {
			fmt.Fprintf(out, "%s  %s  %d/%d tasks  %d/%d turns  %s\n", state.ID, state.Status, len(state.Tasks), state.Config.Limits.MaxTasks, state.Turns, state.Config.Limits.MaxTurns, state.Reason)
			for _, task := range state.Tasks {
				fmt.Fprintf(out, "  %s  %s  %s  %s\n", task.ID, task.Kind, task.Status, task.Error)
				if task.RequestKind != "" {
					fmt.Fprintln(out, "    pending", task.RequestKind)
				}
				if task.Interruption != "" {
					fmt.Fprintln(out, "    interruption", task.Interruption)
				}
			}
		}
		return nil
	case "results":
		if len(args) != 1 {
			return errors.New("results requires PROJECT")
		}
		if _, err := storage.Read(args[0]); err != nil {
			return err
		}
		fmt.Fprintln(out, storage.WorkDir(args[0]))
		return nil
	case "pause", "resume", "answer", "file", "credential", "permission", "retry", "restart":
		control := store.Control{Action: command}
		switch command {
		case "pause", "resume":
			if len(args) != 1 {
				return fmt.Errorf("%s requires PROJECT", command)
			}
		case "retry", "restart":
			if len(args) != 2 {
				return fmt.Errorf("%s requires PROJECT TASK", command)
			}
			control.TaskID = args[1]
		case "answer", "file":
			if len(args) != 3 {
				return fmt.Errorf("%s requires PROJECT TASK INPUT_FILE", command)
			}
			input, err := os.Open(args[2])
			if err != nil {
				return err
			}
			defer input.Close()
			content, err := io.ReadAll(io.LimitReader(input, 8<<20+1))
			if len(content) > 8<<20 {
				return errors.New("input exceeds 8 MiB")
			}
			if err != nil {
				return err
			}
			control.TaskID, control.Input = args[1], string(content)
			if command == "file" {
				control.Format = strings.TrimPrefix(strings.ToLower(filepath.Ext(args[2])), ".")
			}
		case "credential", "permission":
			if len(args) != 3 {
				return fmt.Errorf("%s requires PROJECT TASK and a response", command)
			}
			control.TaskID, control.Input = args[1], args[2]
		}
		if err := storage.QueueControl(args[0], control); err != nil {
			return err
		}
		// If there is no scheduler, apply immediately while holding its lock.
		// Otherwise the running scheduler consumes the durable command.
		if lock, err := storage.Lock(); err == nil {
			defer lock.Close()
			state, err := storage.Read(args[0])
			if err != nil {
				return err
			}
			if _, err := storage.ApplyControls(state); err != nil {
				return err
			}
			fmt.Fprintf(out, "%s: %s\n", state.ID, state.Status)
		} else {
			fmt.Fprintln(out, "Queued", command, "for", args[0])
		}
		return nil
	case "usage":
		if len(args) != 0 {
			return errors.New("usage accepts no arguments")
		}
		r, err := openRuntime(*binary, *data)
		if err != nil {
			return err
		}
		defer r.Close()
		usage, err := r.Usage(context.Background())
		if err != nil {
			return err
		}
		policy, err := storage.Policy()
		if err != nil {
			return err
		}
		lock, lockErr := storage.Lock()
		if lockErr == nil {
			defer lock.Close()
		}
		ledger, err := storage.LoadLedger()
		if err != nil {
			return err
		}
		observeErr := ledger.Observe(time.Now(), usage, policy)
		if lockErr == nil {
			if err := storage.SaveLedger(ledger); err != nil {
				return err
			}
		}
		if observeErr != nil {
			return observeErr
		}
		return printJSON(out, map[string]any{"usage": usage, "policy": policy, "day": ledger.Day, "budget": ledger.Evaluate(time.Now(), policy, 64), "persisted": lockErr == nil})
	case "run":
		runFlags := flag.NewFlagSet("run", flag.ContinueOnError)
		runFlags.SetOutput(out)
		parallel := runFlags.Int("concurrency", 1, "global maximum number of simultaneous agents")
		poll := runFlags.Duration("poll", 30*time.Second, "quota and control poll interval")
		once := runFlags.Bool("once", false, "execute one wave and exit")
		confirmed := runFlags.Bool("confirm-auto-reload-disabled", false, "confirm that automatic purchase of Codex credits is disabled for this account")
		if err := runFlags.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil
			}
			return err
		}
		if runFlags.NArg() != 0 || *parallel < 1 || *parallel > 64 || *poll <= 0 {
			return errors.New("run requires concurrency in 1..64, a positive poll interval and no positional arguments")
		}
		if !*confirmed {
			return errors.New("run requires --confirm-auto-reload-disabled after checking your ChatGPT credit settings")
		}
		lock, err := storage.Lock()
		if err != nil {
			return err
		}
		defer lock.Close()
		states, err := storage.List()
		if err != nil {
			return err
		}
		for _, state := range states {
			if err := storage.Export(state); err != nil {
				return err
			}
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()
		fmt.Fprintln(out, "Scheduler started. Use status from another terminal to monitor progress.")
		vault := credential.Vault{Root: *data}
		options := engine.Options{MaxConcurrent: *parallel, PollInterval: *poll, Once: *once, WaitForInput: !*once, ResolveCredential: vault.Read,
			ResolveCollection: func(project, source string) (model.Artifact, error) { return collection.Latest(*data, project, source) }}
		err = runScheduler(ctx, storage, *binary, *data, options, out)
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			fmt.Fprintln(out, "Scheduler stopped. Checkpoints preserved.")
			return nil
		}
		if err != nil {
			return err
		}
		states, err = storage.List()
		if err != nil {
			return err
		}
		for _, state := range states {
			fmt.Fprintf(out, "%s: %s (%d turns) %s\n", state.ID, state.Status, state.Turns, state.Reason)
		}
		return nil
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}

// Retry a lost app-server process a bounded number of times. The scheduler
// persists reservations before dispatch and the runtime reconciles known threads.
func runScheduler(ctx context.Context, storage *store.Store, binary, cwd string, options engine.Options, out io.Writer) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		r, err := openRuntime(binary, cwd)
		if err == nil {
			err = engine.Run(ctx, storage, r, options)
			_ = r.Close()
		}
		var fatal interface{ Fatal() bool }
		if attempt >= 3 || options.Once || !errors.As(err, &fatal) || !fatal.Fatal() {
			return err
		}
		fmt.Fprintln(out, "Codex connection interrupted; reconciling persisted attempts after a short delay.")
		timer := time.NewTimer(options.PollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func openRuntime(binary, cwd string) (*codex.Runtime, error) {
	path, err := codex.FindBinary(binary)
	if err != nil {
		return nil, err
	}
	cwd, err = filepath.Abs(cwd)
	if err != nil {
		return nil, err
	}
	// The engine cancels and drains work before shutting down the app server.
	return codex.Open(context.Background(), path, cwd)
}

func readConfig(path string) (model.Config, error) {
	var config model.Config
	file, err := os.Open(path)
	if err != nil {
		return config, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return config, err
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return config, errors.New("configuration must be a single JSON object")
	}
	return config, config.Validate()
}

func printJSON(out io.Writer, value any) error {
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}
