package sqlite

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

const (
	legacyImportMaxFileBytes = 64 << 20
	legacyImportMaxLineBytes = 1 << 20
	legacyImportMaxIDBytes   = 512
	legacyImportMaxRecords   = 100_000
)

type ImportResult struct {
	SnapshotID      string
	Facts           int
	Tasks           int
	AlreadyImported bool
}

type legacySnapshot struct {
	facts []memory.Fact
	tasks []memory.Task
	hash  string
}

type legacyImportItem struct {
	sourceKind string
	legacyID   string
	itemID     string
	category   memory.Category
	content    string
	value      []byte
	status     string
	taskState  any
	createdAt  int64
	updatedAt  int64
}

func (s *Store) ImportLegacy(ctx context.Context, sourceDir string) (ImportResult, error) {
	if err := ctx.Err(); err != nil {
		return ImportResult{}, err
	}
	if strings.TrimSpace(sourceDir) == "" {
		return ImportResult{}, fmt.Errorf("sqlite: legacy source directory is required")
	}
	snapshot, err := readLegacySnapshot(sourceDir)
	if err != nil {
		return ImportResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ImportResult{}, err
	}

	result := ImportResult{
		SnapshotID: snapshot.hash,
		Facts:      len(snapshot.facts),
		Tasks:      len(snapshot.tasks),
	}
	err = s.writeTx(ctx, func(tx *sql.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var previousHash string
		var previousFacts, previousTasks int
		err := tx.QueryRow(`SELECT source_hash, fact_count, task_count FROM memory_import_state WHERE owner_id = ?`, string(s.ownerID)).Scan(&previousHash, &previousFacts, &previousTasks)
		switch {
		case err == nil && previousHash == snapshot.hash:
			result.Facts = previousFacts
			result.Tasks = previousTasks
			result.AlreadyImported = true
			return nil
		case err != nil && !errors.Is(err, sql.ErrNoRows):
			return fmt.Errorf("sqlite: read legacy import state: %w", err)
		}

		if _, err := tx.Exec(`DELETE FROM memory_items WHERE owner_id = ? AND item_id IN (SELECT item_id FROM memory_imported_items WHERE owner_id = ?)`, string(s.ownerID), string(s.ownerID)); err != nil {
			return fmt.Errorf("sqlite: clear stale legacy staging items: %w", err)
		}
		if _, err := tx.Exec(`DELETE FROM memory_imported_items WHERE owner_id = ?`, string(s.ownerID)); err != nil {
			return fmt.Errorf("sqlite: clear stale legacy import mappings: %w", err)
		}
		if _, err := tx.Exec(`DELETE FROM memory_import_state WHERE owner_id = ?`, string(s.ownerID)); err != nil {
			return fmt.Errorf("sqlite: clear stale legacy import state: %w", err)
		}

		items, err := snapshot.items()
		if err != nil {
			return err
		}
		for _, item := range items {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := insertLegacyImportItem(tx, s.ownerID, item); err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO memory_import_state (owner_id, source_hash, fact_count, task_count, imported_at) VALUES (?, ?, ?, ?, ?)`, string(s.ownerID), snapshot.hash, len(snapshot.facts), len(snapshot.tasks), time.Now().UnixNano()); err != nil {
			return fmt.Errorf("sqlite: record legacy import state: %w", err)
		}
		return nil
	})
	if err != nil {
		return ImportResult{}, fmt.Errorf("sqlite: import legacy snapshot: %w", err)
	}
	return result, nil
}

func readLegacySnapshot(sourceDir string) (legacySnapshot, error) {
	root, err := os.OpenRoot(sourceDir)
	if err != nil {
		return legacySnapshot{}, fmt.Errorf("sqlite: open legacy source directory: %w", err)
	}
	defer root.Close()

	factsData, err := readLegacyRootFile(root, filepath.Join("ltm", "facts.jsonl"))
	if err != nil {
		return legacySnapshot{}, fmt.Errorf("sqlite: read legacy facts: %w", err)
	}
	tasksData, err := readLegacyRootFile(root, filepath.Join("mtm", "tasks.jsonl"))
	if err != nil {
		return legacySnapshot{}, fmt.Errorf("sqlite: read legacy tasks: %w", err)
	}
	facts, err := parseLegacyFacts(factsData)
	if err != nil {
		return legacySnapshot{}, fmt.Errorf("sqlite: parse legacy facts: %w", err)
	}
	tasks, err := parseLegacyTasks(tasksData)
	if err != nil {
		return legacySnapshot{}, fmt.Errorf("sqlite: parse legacy tasks: %w", err)
	}
	hash := sha256.New()
	writeSnapshotPart(hash, "facts", factsData)
	writeSnapshotPart(hash, "tasks", tasksData)
	return legacySnapshot{facts: facts, tasks: tasks, hash: hex.EncodeToString(hash.Sum(nil))}, nil
}

func readLegacyFile(path string) ([]byte, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return readLegacyRootFile(root, filepath.Base(path))
}

func readLegacyRootFile(root *os.Root, name string) ([]byte, error) {
	info, err := root.Lstat(name)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%s is a symlink", name)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", name)
	}
	if info.Size() > legacyImportMaxFileBytes {
		return nil, fmt.Errorf("%s exceeds %d bytes", name, legacyImportMaxFileBytes)
	}

	file, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil {
		return nil, err
	}
	pathInfo, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !openedInfo.Mode().IsRegular() || !os.SameFile(info, openedInfo) || pathInfo.Mode()&os.ModeSymlink != 0 || !pathInfo.Mode().IsRegular() || !os.SameFile(openedInfo, pathInfo) {
		return nil, fmt.Errorf("%s changed while opening", name)
	}
	if openedInfo.Size() > legacyImportMaxFileBytes {
		return nil, fmt.Errorf("%s exceeds %d bytes", name, legacyImportMaxFileBytes)
	}
	data, err := io.ReadAll(io.LimitReader(file, legacyImportMaxFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > legacyImportMaxFileBytes {
		return nil, fmt.Errorf("%s exceeds %d bytes", name, legacyImportMaxFileBytes)
	}
	return data, nil
}

func parseLegacyFacts(data []byte) ([]memory.Fact, error) {
	var facts []memory.Fact
	seen := make(map[string]struct{})
	err := scanLegacyJSONL(data, func(line []byte, lineNumber int) error {
		var fact memory.Fact
		if err := json.Unmarshal(line, &fact); err != nil {
			return fmt.Errorf("line %d: %w", lineNumber, err)
		}
		if err := validateLegacyID(fact.ID); err != nil {
			return fmt.Errorf("line %d: fact %w", lineNumber, err)
		}
		if _, ok := seen[fact.ID]; ok {
			return fmt.Errorf("line %d: duplicate fact id %q", lineNumber, fact.ID)
		}
		seen[fact.ID] = struct{}{}
		facts = append(facts, fact)
		return nil
	})
	return facts, err
}

func parseLegacyTasks(data []byte) ([]memory.Task, error) {
	var tasks []memory.Task
	seen := make(map[string]struct{})
	err := scanLegacyJSONL(data, func(line []byte, lineNumber int) error {
		var task memory.Task
		if err := json.Unmarshal(line, &task); err != nil {
			return fmt.Errorf("line %d: %w", lineNumber, err)
		}
		if err := validateLegacyID(task.ID); err != nil {
			return fmt.Errorf("line %d: task %w", lineNumber, err)
		}
		if _, ok := seen[task.ID]; ok {
			return fmt.Errorf("line %d: duplicate task id %q", lineNumber, task.ID)
		}
		seen[task.ID] = struct{}{}
		if task.Status != "open" && task.Status != "closed" {
			return fmt.Errorf("line %d: task %q has unsupported status %q", lineNumber, task.ID, task.Status)
		}
		tasks = append(tasks, task)
		return nil
	})
	return tasks, err
}

func scanLegacyJSONL(data []byte, visit func([]byte, int) error) error {
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 64*1024), legacyImportMaxLineBytes)
	lineNumber := 0
	recordCount := 0
	for scanner.Scan() {
		lineNumber++
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		recordCount++
		if recordCount > legacyImportMaxRecords {
			return fmt.Errorf("line %d: exceeds %d records per file", lineNumber, legacyImportMaxRecords)
		}
		if err := visit(bytes.Clone(line), lineNumber); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("scan JSONL: %w", err)
	}
	return nil
}

func validateLegacyID(id string) error {
	if id == "" || strings.TrimSpace(id) != id {
		return fmt.Errorf("id must be non-empty and trimmed")
	}
	if len(id) > legacyImportMaxIDBytes {
		return fmt.Errorf("id exceeds %d bytes", legacyImportMaxIDBytes)
	}
	return nil
}

func writeSnapshotPart(hash io.Writer, name string, data []byte) {
	_, _ = io.WriteString(hash, name)
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(data)))
	_, _ = hash.Write(length[:])
	_, _ = hash.Write(data)
}

func (snapshot legacySnapshot) items() ([]legacyImportItem, error) {
	items := make([]legacyImportItem, 0, len(snapshot.facts)+len(snapshot.tasks))
	for _, fact := range snapshot.facts {
		value, err := json.Marshal(fact)
		if err != nil {
			return nil, fmt.Errorf("sqlite: encode legacy fact %q: %w", fact.ID, err)
		}
		items = append(items, legacyImportItem{
			sourceKind: "fact",
			legacyID:   fact.ID,
			itemID:     "legacy:fact:" + fact.ID,
			category:   memory.CategoryLegacy,
			content:    fact.Content,
			value:      value,
			status:     "active",
			createdAt:  legacyTimestamp(fact.CreatedAt),
			updatedAt:  legacyTimestamp(fact.UpdatedAt),
		})
	}
	for _, task := range snapshot.tasks {
		value, err := json.Marshal(task)
		if err != nil {
			return nil, fmt.Errorf("sqlite: encode legacy task %q: %w", task.ID, err)
		}
		status := "active"
		if task.Status == "closed" {
			status = "archived"
		}
		items = append(items, legacyImportItem{
			sourceKind: "task",
			legacyID:   task.ID,
			itemID:     "legacy:task:" + task.ID,
			category:   memory.CategoryTask,
			content:    task.Title,
			value:      value,
			status:     status,
			taskState:  task.Status,
			createdAt:  legacyTimestamp(task.CreatedAt),
			updatedAt:  legacyTimestamp(task.UpdatedAt),
		})
	}
	return items, nil
}

func legacyTimestamp(value time.Time) int64 {
	if value.IsZero() {
		return 0
	}
	return value.UnixNano()
}

func insertLegacyImportItem(tx *sql.Tx, ownerID memory.OwnerID, item legacyImportItem) error {
	const provenance = `[]`
	if _, err := tx.Exec(`INSERT INTO memory_items (
		owner_id, item_id, legacy_id, source_type, canonical_key, category,
		scope_kind, scope_id, content, value_json, tags_json, status, task_state,
		locked, revision, provenance_json, created_at, updated_at
	) VALUES (?, ?, ?, 'legacy', '', ?, 'global', '', ?, ?, '[]', ?, ?, 0, 1, ?, ?, ?)`,
		string(ownerID), item.itemID, item.legacyID, string(item.category), item.content, item.value,
		item.status, item.taskState, provenance, item.createdAt, item.updatedAt); err != nil {
		return fmt.Errorf("sqlite: insert legacy %s %q: %w", item.sourceKind, item.legacyID, err)
	}
	if _, err := tx.Exec(`INSERT INTO memory_revisions (
		owner_id, item_id, revision, category, scope_kind, scope_id, canonical_key,
		content, value_json, tags_json, status, locked, provenance_json, reason_code, created_at
	) VALUES (?, ?, 1, ?, 'global', '', '', ?, ?, '[]', ?, 0, ?, 'legacy_import', ?)`,
		string(ownerID), item.itemID, string(item.category), item.content, item.value, item.status, provenance, item.createdAt); err != nil {
		return fmt.Errorf("sqlite: record legacy %s %q revision: %w", item.sourceKind, item.legacyID, err)
	}
	if _, err := tx.Exec(`INSERT INTO memory_imported_items (owner_id, source_kind, legacy_id, item_id) VALUES (?, ?, ?, ?)`, string(ownerID), item.sourceKind, item.legacyID, item.itemID); err != nil {
		return fmt.Errorf("sqlite: map legacy %s %q: %w", item.sourceKind, item.legacyID, err)
	}
	return nil
}
