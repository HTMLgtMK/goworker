package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestLegacyImportValidationRejectsUnsafeOrAmbiguousSources(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   string
		want bool
	}{
		{name: "empty", id: "", want: true},
		{name: "whitespace", id: "  ", want: true},
		{name: "padded", id: " id ", want: true},
		{name: "too long", id: strings.Repeat("x", legacyImportMaxIDBytes+1), want: true},
		{name: "valid", id: "legacy-id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateLegacyID(tc.id)
			if (err != nil) != tc.want {
				t.Fatalf("validateLegacyID(%q) error = %v, wantError=%t", tc.id, err, tc.want)
			}
		})
	}

	if _, err := parseLegacyFacts([]byte("{}\n{}\n")); err == nil {
		t.Fatal("facts with missing IDs were accepted")
	}
	if _, err := parseLegacyFacts([]byte("{\"id\":\"same\"}\n{\"id\":\"same\"}\n")); err == nil {
		t.Fatal("duplicate fact IDs were accepted")
	}
	if _, err := parseLegacyTasks([]byte("{\"id\":\"task\",\"status\":\"queued\"}\n")); err == nil {
		t.Fatal("unsupported task state was accepted")
	}
	if _, err := parseLegacyTasks([]byte("{\"id\":\"same\",\"status\":\"open\"}\n{\"id\":\"same\",\"status\":\"closed\"}\n")); err == nil {
		t.Fatal("duplicate task IDs were accepted")
	}
	if err := scanLegacyJSONL(bytes.Repeat([]byte("x"), legacyImportMaxLineBytes+1), func([]byte, int) error { return nil }); err == nil {
		t.Fatal("oversized JSONL line was accepted")
	}
}

func TestParseLegacyFactsRejectsTooManyRecords(t *testing.T) {
	const recordCount = 100_001
	data := make([]byte, 0, recordCount*40)
	for i := 0; i < recordCount; i++ {
		data = append(data, `{"id":"fact-`...)
		data = strconv.AppendInt(data, int64(i), 10)
		data = append(data, `","content":"x"}`...)
		data = append(data, '\n')
	}
	if len(data) > legacyImportMaxFileBytes {
		t.Fatalf("test fixture is %d bytes, exceeds per-file cap of %d", len(data), legacyImportMaxFileBytes)
	}

	if _, err := parseLegacyFacts(data); err == nil {
		t.Fatalf("parseLegacyFacts() accepted %d records under the %d-byte file cap", recordCount, legacyImportMaxFileBytes)
	}
}

func TestImportLegacyRejectsParentDirectorySymlinks(t *testing.T) {
	for _, tc := range []struct {
		name         string
		directory    string
		filename     string
		outsideEntry string
	}{
		{name: "ltm", directory: "ltm", filename: "facts.jsonl", outsideEntry: `{"id":"escaped-fact","content":"outside"}`},
		{name: "mtm", directory: "mtm", filename: "tasks.jsonl", outsideEntry: `{"id":"escaped-task","title":"outside","status":"open"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			sourceRoot := filepath.Join(base, "selected-source")
			outsideRoot := filepath.Join(base, "outside-source")
			outsideDirectory := filepath.Join(outsideRoot, tc.directory)
			if err := os.MkdirAll(sourceRoot, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(outsideDirectory, 0o700); err != nil {
				t.Fatal(err)
			}
			outsideFile := filepath.Join(outsideDirectory, tc.filename)
			if err := os.WriteFile(outsideFile, []byte(tc.outsideEntry+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outsideDirectory, filepath.Join(sourceRoot, tc.directory)); err != nil {
				t.Fatal(err)
			}

			store := newImportTestStore(t, "owner-import-symlink-"+tc.name)
			if _, err := store.ImportLegacy(context.Background(), sourceRoot); err == nil {
				t.Fatalf("ImportLegacy() accepted %s parent symlink and read outside source file %s; imported items: %+v", tc.directory, outsideFile, importedMemoryItems(t, store))
			}
		})
	}
}

func TestReadLegacyFileRejectsSymlinkNonRegularAndOversizedFiles(t *testing.T) {
	base := t.TempDir()
	target := filepath.Join(base, "target.jsonl")
	if err := os.WriteFile(target, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	symlink := filepath.Join(base, "link.jsonl")
	if err := os.Symlink(target, symlink); err != nil {
		t.Fatal(err)
	}
	if _, err := readLegacyFile(symlink); err == nil {
		t.Fatal("symlinked legacy file was accepted")
	}
	if _, err := readLegacyFile(base); err == nil {
		t.Fatal("directory was accepted as a legacy file")
	}
	oversized := filepath.Join(base, "oversized.jsonl")
	file, err := os.Create(oversized)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Truncate(legacyImportMaxFileBytes + 1); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := readLegacyFile(oversized); err == nil {
		t.Fatal("oversized legacy file was accepted")
	}
}

func TestImportLegacyHandlesEmptySnapshotAndRejectsEmptySourcePath(t *testing.T) {
	store := newImportTestStore(t, "owner-import-empty")
	if _, err := store.ImportLegacy(context.Background(), " "); err == nil {
		t.Fatal("empty legacy source directory was accepted")
	}
	result, err := store.ImportLegacy(context.Background(), t.TempDir())
	if err != nil {
		t.Fatalf("import empty legacy snapshot: %v", err)
	}
	if result.Facts != 0 || result.Tasks != 0 || result.SnapshotID == "" {
		t.Fatalf("empty snapshot result = %+v", result)
	}
}

func TestImportLegacyProjectsRealFormatFixture(t *testing.T) {
	store := newImportTestStore(t, "owner-import-fixture")
	result, err := store.ImportLegacy(context.Background(), filepath.Join("testdata", "legacy"))
	if err != nil {
		t.Fatalf("ImportLegacy() error = %v", err)
	}
	if result.Facts != 2 || result.Tasks != 2 || result.AlreadyImported {
		t.Fatalf("unexpected import result: %+v", result)
	}

	items := importedMemoryItems(t, store)
	if len(items) != 4 {
		t.Fatalf("imported %d items, want 4: %+v", len(items), items)
	}
	byLegacyID := make(map[string]importedMemoryItem, len(items))
	for _, item := range items {
		byLegacyID[item.legacyID] = item
		if item.ownerID != string(store.ownerID) {
			t.Errorf("item %q owner = %q, want %q", item.legacyID, item.ownerID, store.ownerID)
		}
		if item.sourceType != "legacy" || item.scopeKind != "global" || item.scopeID != "" {
			t.Errorf("item %q has unexpected source/scope: %+v", item.legacyID, item)
		}
	}

	for _, id := range []string{"fact-known", "fact-unknown"} {
		item, ok := byLegacyID[id]
		if !ok {
			t.Fatalf("missing imported fact %q", id)
		}
		if item.category != string(memory.CategoryLegacy) || item.status != "active" || item.content == "" {
			t.Errorf("fact %q was not conservatively projected: %+v", id, item)
		}
	}
	unknownFact := byLegacyID["fact-unknown"]
	if !strings.Contains(string(unknownFact.value), `"source":"unknown-plugin:abc"`) {
		t.Errorf("unknown fact source metadata was not retained: %s", unknownFact.value)
	}
	if string(unknownFact.provenance) != "[]" {
		t.Errorf("legacy fact was assigned invented evidence: %s", unknownFact.provenance)
	}

	openTask := byLegacyID["task-open"]
	if openTask.category != string(memory.CategoryTask) || openTask.status != "active" || openTask.taskState != "open" {
		t.Errorf("open task projection = %+v", openTask)
	}
	closedTask := byLegacyID["task-closed"]
	if closedTask.category != string(memory.CategoryTask) || closedTask.status != "archived" || closedTask.taskState != "closed" {
		t.Errorf("closed task projection = %+v", closedTask)
	}
	var task memory.Task
	if err := json.Unmarshal(openTask.value, &task); err != nil {
		t.Fatalf("decode retained legacy task: %v", err)
	}
	if task.ID != "task-open" || task.Title != "Repair config parsing" || task.Status != "open" {
		t.Errorf("legacy task identity/payload was not retained: %+v", task)
	}
}

func TestImportLegacyIsIdempotent(t *testing.T) {
	store := newImportTestStore(t, "owner-import-retry")
	source := filepath.Join("testdata", "legacy")
	first, err := store.ImportLegacy(context.Background(), source)
	if err != nil {
		t.Fatalf("first ImportLegacy() error = %v", err)
	}
	second, err := store.ImportLegacy(context.Background(), source)
	if err != nil {
		t.Fatalf("retry ImportLegacy() error = %v", err)
	}
	if !second.AlreadyImported || first.SnapshotID != second.SnapshotID {
		t.Fatalf("retry result = %+v, first result = %+v", second, first)
	}
	if got := len(importedMemoryItems(t, store)); got != first.Facts+first.Tasks {
		t.Fatalf("retry created duplicates: got %d items, want %d", got, first.Facts+first.Tasks)
	}
}

func TestImportLegacyCanceledSnapshotCanBeRetried(t *testing.T) {
	store := newImportTestStore(t, "owner-import-cancel")
	source := filepath.Join("testdata", "legacy")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.ImportLegacy(ctx, source); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ImportLegacy() error = %v, want context.Canceled", err)
	}
	if got := len(importedMemoryItems(t, store)); got != 0 {
		t.Fatalf("canceled import wrote %d items", got)
	}
	if _, err := store.ImportLegacy(context.Background(), source); err != nil {
		t.Fatalf("retry after cancellation: %v", err)
	}
}

func TestImportLegacyRejectsMalformedSnapshotWithoutPartialWrites(t *testing.T) {
	store := newImportTestStore(t, "owner-import-malformed")
	source := writeLegacySource(t,
		"{\"id\":\"fact-ok\",\"content\":\"valid fact\"}\n",
		`{"id":"task-bad","status":`,
	)
	if _, err := store.ImportLegacy(context.Background(), source); err == nil {
		t.Fatal("ImportLegacy() accepted malformed JSONL")
	}
	if got := len(importedMemoryItems(t, store)); got != 0 {
		t.Fatalf("failed import wrote %d items", got)
	}

	if err := os.WriteFile(filepath.Join(source, "mtm", "tasks.jsonl"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	result, err := store.ImportLegacy(context.Background(), source)
	if err != nil {
		t.Fatalf("retry after correcting malformed source: %v", err)
	}
	if result.Facts != 1 || result.Tasks != 0 {
		t.Fatalf("retry result = %+v", result)
	}
}

func TestImportLegacyRollsBackInterruptedWriteAndCanRetry(t *testing.T) {
	store := newImportTestStore(t, "owner-import-interruption")
	source := writeLegacySource(t,
		"{\"id\":\"fact-before\",\"content\":\"first row\"}\n",
		"{\"id\":\"task-fail\",\"title\":\"second row\",\"status\":\"open\"}\n",
	)
	if _, err := store.db.Exec(`CREATE TRIGGER interrupt_legacy_import BEFORE INSERT ON memory_items WHEN NEW.legacy_id = 'task-fail' BEGIN SELECT RAISE(ABORT, 'injected interruption'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ImportLegacy(context.Background(), source); err == nil {
		t.Fatal("ImportLegacy() succeeded despite an interrupted write")
	}
	if got := len(importedMemoryItems(t, store)); got != 0 {
		t.Fatalf("interrupted import left %d partial items", got)
	}
	if _, err := store.db.Exec(`DROP TRIGGER interrupt_legacy_import`); err != nil {
		t.Fatal(err)
	}
	result, err := store.ImportLegacy(context.Background(), source)
	if err != nil {
		t.Fatalf("retry after interrupted write: %v", err)
	}
	if result.Facts != 1 || result.Tasks != 1 || result.AlreadyImported {
		t.Fatalf("retry result = %+v", result)
	}
}

func TestImportLegacyReplacesStaleStagingSnapshot(t *testing.T) {
	store := newImportTestStore(t, "owner-import-stale")
	source := writeLegacySource(t,
		"{\"id\":\"fact-stale\",\"content\":\"old value\"}\n",
		"{\"id\":\"task-stable\",\"title\":\"old title\",\"status\":\"open\"}\n",
	)
	if _, err := store.ImportLegacy(context.Background(), source); err != nil {
		t.Fatalf("initial import: %v", err)
	}
	source = writeLegacySource(t,
		"{\"id\":\"fact-fresh\",\"content\":\"new value\"}\n",
		"{\"id\":\"task-stable\",\"title\":\"new title\",\"status\":\"closed\"}\n",
	)
	result, err := store.ImportLegacy(context.Background(), source)
	if err != nil {
		t.Fatalf("reconcile changed snapshot: %v", err)
	}
	if result.Facts != 1 || result.Tasks != 1 || result.AlreadyImported {
		t.Fatalf("reconciliation result = %+v", result)
	}
	items := importedMemoryItems(t, store)
	if len(items) != 2 {
		t.Fatalf("reconciled item count = %d, want 2: %+v", len(items), items)
	}
	byLegacyID := make(map[string]importedMemoryItem, len(items))
	for _, item := range items {
		byLegacyID[item.legacyID] = item
	}
	if _, ok := byLegacyID["fact-stale"]; ok {
		t.Fatal("stale fact survived snapshot replacement")
	}
	if got := byLegacyID["fact-fresh"].content; got != "new value" {
		t.Errorf("fresh fact content = %q", got)
	}
	closedTask := byLegacyID["task-stable"]
	if closedTask.status != "archived" || closedTask.taskState != "closed" || !strings.Contains(string(closedTask.value), "new title") {
		t.Errorf("updated task projection = %+v", closedTask)
	}
}

func newImportTestStore(t *testing.T, owner string) *Store {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "memory.sqlite"), memory.OwnerID(owner))
	if err != nil {
		t.Fatalf("Open(): %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("Close(): %v", err)
		}
	})
	return store
}

type importedMemoryItem struct {
	ownerID    string
	itemID     string
	legacyID   string
	category   string
	scopeKind  string
	scopeID    string
	content    string
	status     string
	taskState  string
	value      []byte
	provenance []byte
	sourceType string
}

func importedMemoryItems(t *testing.T, store *Store) []importedMemoryItem {
	t.Helper()
	rows, err := store.db.Query(`SELECT owner_id, item_id, legacy_id, category, scope_kind, scope_id, content, status, COALESCE(task_state, ''), value_json, provenance_json, source_type FROM memory_items WHERE owner_id = ? ORDER BY item_id`, string(store.ownerID))
	if err != nil {
		t.Fatalf("query imported items: %v", err)
	}
	defer rows.Close()
	var items []importedMemoryItem
	for rows.Next() {
		var item importedMemoryItem
		var value, provenance sql.NullString
		if err := rows.Scan(&item.ownerID, &item.itemID, &item.legacyID, &item.category, &item.scopeKind, &item.scopeID, &item.content, &item.status, &item.taskState, &value, &provenance, &item.sourceType); err != nil {
			t.Fatalf("scan imported item: %v", err)
		}
		item.value = []byte(value.String)
		item.provenance = []byte(provenance.String)
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate imported items: %v", err)
	}
	return items
}

func writeLegacySource(t *testing.T, facts, tasks string) string {
	t.Helper()
	root := t.TempDir()
	for path, contents := range map[string]string{
		filepath.Join(root, "ltm", "facts.jsonl"): facts,
		filepath.Join(root, "mtm", "tasks.jsonl"): tasks,
	} {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}
