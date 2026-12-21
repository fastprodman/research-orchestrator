package store

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"research-orchestrator/internal/model"
	"research-orchestrator/internal/quota"
)

func TestCompactSnapshotsReuseContentAndHydrateOnRestart(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "compact")
	large := strings.Repeat("research data row\n", 1024)
	state.Tasks = []model.Task{{
		ID: "research", Prompt: "short prompt", Status: "done", Result: large,
		PriorResult: large, Input: large, Attempts: 1,
		Artifacts: []model.Artifact{{Name: "rows", Format: "md", Content: large, Attempt: 1}},
	}}
	state.Conclusion = large
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	state.Status = "completed"
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	blobDir := filepath.Join(s.projectDir(state.ID), "blobs")
	blobs, err := os.ReadDir(blobDir)
	if err != nil || len(blobs) != 1 {
		t.Fatalf("expected one deduplicated blob, got %v, err=%v", blobs, err)
	}
	blobName := contentDigest(large)
	if blobs[0].Name() != blobName {
		t.Fatalf("wrong blob name: %s", blobs[0].Name())
	}
	snapshot, err := os.ReadFile(s.stateFile(state.ID))
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot) >= len(large) || !bytes.Contains(snapshot, []byte(`"$sha256"`)) {
		t.Fatalf("snapshot did not compact large fields (%d bytes)", len(snapshot))
	}
	historyDir := filepath.Join(s.projectDir(state.ID), "history")
	history, err := os.ReadDir(historyDir)
	if err != nil || len(history) != 2 {
		t.Fatalf("history=%v, err=%v", history, err)
	}
	for _, entry := range history {
		data, err := os.ReadFile(filepath.Join(historyDir, entry.Name()))
		if err != nil || len(data) >= len(large) {
			t.Fatalf("history snapshot not compact: %v, %d bytes", err, len(data))
		}
	}
	if err := s.Save(state); err != nil {
		t.Fatal(err)
	}
	historyAfter, err := os.ReadDir(historyDir)
	if err != nil || len(historyAfter) != len(history) {
		t.Fatalf("unchanged state wrote duplicate history: %v", err)
	}
	reopened, err := Open(s.root)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Read(state.ID)
	if err != nil || !reflect.DeepEqual(got, state) {
		t.Fatalf("state did not hydrate faithfully: err=%v", err)
	}
	artifact, err := os.ReadFile(filepath.Join(s.WorkDir(state.ID), "research.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(artifact) >= len(large) || bytes.Contains(artifact, []byte(`"input"`)) {
		t.Fatalf("task export retained large data or operator input")
	}
	var exported struct {
		Task diskTask `json:"task"`
	}
	if err := json.Unmarshal(artifact, &exported); err != nil {
		t.Fatal(err)
	}
	var ref blobReference
	if err := json.Unmarshal(exported.Task.Result, &ref); err != nil || ref.Path == "" {
		t.Fatalf("export did not link large result: %+v, %v", ref, err)
	}
	for _, path := range []string{ref.Path, exported.Task.Artifacts[0].Path} {
		data, err := os.ReadFile(filepath.Join(s.WorkDir(state.ID), filepath.FromSlash(path)))
		if err != nil || string(data) != large {
			t.Fatalf("separately accessible export %q failed: %v", path, err)
		}
	}
}

func TestReadLegacyInlineSnapshotAndPreserveHistory(t *testing.T) {
	s := openTestStore(t)
	state := createProject(t, s, "legacy")
	state.Tasks = []model.Task{{
		ID: "research", Status: "done", Prompt: "Test", Result: strings.Repeat("legacy ", 1024),
		Attempts: 1, Artifacts: []model.Artifact{{Name: "data", Format: "json", Content: "[1,2]", Attempt: 1}},
	}}
	if err := writeJSON(s.stateFile(state.ID), state); err != nil {
		t.Fatal(err)
	}
	legacy, err := os.ReadFile(s.stateFile(state.ID))
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Read(state.ID)
	if err != nil || !reflect.DeepEqual(got, state) {
		t.Fatalf("legacy snapshot failed to load: %v", err)
	}
	if err := s.Save(got); err != nil {
		t.Fatal(err)
	}
	historyDir := filepath.Join(s.projectDir(state.ID), "history")
	history, err := os.ReadDir(historyDir)
	if err != nil || len(history) != 1 {
		t.Fatalf("history=%v, err=%v", history, err)
	}
	preserved, err := os.ReadFile(filepath.Join(historyDir, history[0].Name()))
	if err != nil || !bytes.Equal(legacy, preserved) {
		t.Fatalf("legacy snapshot was not preserved: %v", err)
	}
}

func TestReadRejectsCorruptOrUnsafeContentReferences(t *testing.T) {
	for _, mode := range []string{"corrupt", "missing", "unsafe", "wrong size"} {
		t.Run(mode, func(t *testing.T) {
			s := openTestStore(t)
			state := createProject(t, s, "blobs")
			content := strings.Repeat("large", 1024)
			state.Tasks = []model.Task{{ID: "research", Result: content}}
			if err := s.Save(state); err != nil {
				t.Fatal(err)
			}
			path := s.blobPath(state.ID, contentDigest(content))
			switch mode {
			case "corrupt":
				if err := os.WriteFile(path, bytes.Repeat([]byte("x"), len(content)), 0600); err != nil {
					t.Fatal(err)
				}
			case "missing":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			default:
				data, err := os.ReadFile(s.stateFile(state.ID))
				if err != nil {
					t.Fatal(err)
				}
				var snapshot diskState
				if err := json.Unmarshal(data, &snapshot); err != nil {
					t.Fatal(err)
				}
				ref := blobReference{SHA256: contentDigest(content), Bytes: len(content) + 1}
				if mode == "unsafe" {
					ref.SHA256 = "../state.json"
				}
				snapshot.Tasks[0].Result, err = json.Marshal(ref)
				if err != nil {
					t.Fatal(err)
				}
				if err := writeJSON(s.stateFile(state.ID), snapshot); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Read(state.ID); err == nil {
				t.Fatalf("invalid content reference %q accepted", mode)
			}
		})
	}
}

func TestPolicyAndLedgerRoundTrip(t *testing.T) {
	s := openTestStore(t)
	policy, err := s.Policy()
	if err != nil || policy != quota.DefaultPolicy() {
		t.Fatalf("default policy=%+v, err=%v", policy, err)
	}
	policy.DailyPercent = 9
	if err := s.SetPolicy(policy); err != nil {
		t.Fatal(err)
	}
	gotPolicy, err := s.Policy()
	if err != nil || gotPolicy != policy {
		t.Fatalf("saved policy=%+v, err=%v", gotPolicy, err)
	}
	bad := policy
	bad.DailyPercent = -1
	if err := s.SetPolicy(bad); err == nil {
		t.Fatal("invalid policy accepted")
	}
	if got, err := s.Policy(); err != nil || got != policy {
		t.Fatalf("bad policy changed snapshot: %+v, %v", got, err)
	}
	path := filepath.Join(s.root, "policy.json")
	if err := writeFile(path, []byte(`{"unexpected":true}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Policy(); err == nil {
		t.Fatal("invalid policy file silently accepted")
	}
	ledger, err := s.LoadLedger()
	if err != nil || !reflect.DeepEqual(ledger, quota.Ledger{}) {
		t.Fatalf("initial ledger=%+v, err=%v", ledger, err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	ledger = quota.Ledger{AccountID: "account", Timezone: "Europe/Riga", Day: "2026-12-21",
		Spent: 4, ObservedAt: now, Usage: model.Usage{AccountID: "account", Allowed: true}}
	if err := s.SaveLedger(ledger); err != nil {
		t.Fatal(err)
	}
	gotLedger, err := s.LoadLedger()
	if err != nil || !reflect.DeepEqual(gotLedger, ledger) {
		t.Fatalf("ledger=%+v, err=%v", gotLedger, err)
	}
	if err := writeFile(filepath.Join(s.root, "ledger.json"), []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LoadLedger(); err == nil {
		t.Fatal("incomplete persisted ledger treated as a fresh account")
	}
}
