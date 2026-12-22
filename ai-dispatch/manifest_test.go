package dispatch

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "feature", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return data
}

func TestParseManifest_ValidFixture(t *testing.T) {
	m, err := ParseManifest(readFixture(t, "manifest_valid.json"))
	if err != nil {
		t.Fatalf("ParseManifest: %v", err)
	}
	normalized, err := ValidateManifest(m, ManifestOptions{})
	if err != nil {
		t.Fatalf("ValidateManifest: %v", err)
	}
	if len(normalized.Tasks) != 7 {
		t.Fatalf("tasks = %d, want 7", len(normalized.Tasks))
	}
	byKey := map[string]ManifestTask{}
	for _, tk := range normalized.Tasks {
		byKey[tk.Key] = tk
	}
	if got := byKey["T005"].DependsOn; len(got) != 2 || got[0] != "T002" || got[1] != "T003" {
		t.Errorf("T005 deps = %v", got)
	}
	if string(byKey["T007"].Kind) != "general" {
		t.Errorf("T007 kind = %q, want general", byKey["T007"].Kind)
	}
	if string(byKey["T001"].Kind) != "code" {
		t.Errorf("T001 kind = %q, want default code", byKey["T001"].Kind)
	}
	// 3 层：T001/T002 无依赖；T003/T004 在第二层；T005/T006 第三层；T007 第四层。
	depth := map[string]int{"T001": 0, "T002": 0, "T003": 1, "T004": 1, "T005": 2, "T006": 2, "T007": 3}
	for _, tk := range normalized.Tasks {
		for _, dep := range tk.DependsOn {
			if depth[dep] >= depth[tk.Key] {
				t.Errorf("edge %s -> %s violates layering", dep, tk.Key)
			}
		}
	}
}

func TestFingerprint_StableAcrossWhitespace(t *testing.T) {
	base, err := ParseManifest(readFixture(t, "manifest_valid.json"))
	if err != nil {
		t.Fatal(err)
	}
	norm, err := ValidateManifest(base, ManifestOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fp1 := Fingerprint(norm)

	padded := base
	padded.Title = "  " + base.Title + "  "
	padded.Tasks = append([]ManifestTask(nil), base.Tasks...)
	padded.Tasks[0].Title = " " + padded.Tasks[0].Title + "\t"
	padded.Tasks[0].Prompt = "  " + padded.Tasks[0].Prompt + "\n"
	norm2, err := ValidateManifest(padded, ManifestOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if Fingerprint(norm2) != fp1 {
		t.Fatal("fingerprint should ignore surrounding whitespace")
	}

	changed := norm
	changed.Tasks = append([]ManifestTask(nil), norm.Tasks...)
	changed.Tasks[0].Title = norm.Tasks[0].Title + " v2"
	if Fingerprint(changed) == fp1 {
		t.Fatal("different content must change fingerprint")
	}
}

func TestFingerprint_DependsOrderInsensitive(t *testing.T) {
	a := Manifest{Title: "x", Tasks: []ManifestTask{
		{Key: "T001", Title: "a"},
		{Key: "T002", Title: "b"},
		{Key: "T003", Title: "c", DependsOn: []string{"T001", "T002"}},
	}}
	b := Manifest{Title: "x", Tasks: []ManifestTask{
		{Key: "T001", Title: "a"},
		{Key: "T002", Title: "b"},
		{Key: "T003", Title: "c", DependsOn: []string{"T002", "T001"}},
	}}
	na, err := ValidateManifest(a, ManifestOptions{})
	if err != nil {
		t.Fatal(err)
	}
	nb, err := ValidateManifest(b, ManifestOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if Fingerprint(na) != Fingerprint(nb) {
		t.Fatal("depends_on ordering must not change fingerprint")
	}
}

func TestValidateManifest_RejectsBadFixtures(t *testing.T) {
	cases := []struct {
		fixture string
		want    string
	}{
		{"manifest_cycle.json", "cycle"},
		{"manifest_unknown_dep.json", "T099"},
		{"manifest_empty_title.json", "title is required"},
		{"manifest_duplicate_key.json", "duplicate key"},
		{"manifest_too_many.json", "too many tasks"},
	}
	for _, tc := range cases {
		t.Run(tc.fixture, func(t *testing.T) {
			m, err := ParseManifest(readFixture(t, tc.fixture))
			if err != nil {
				t.Fatalf("ParseManifest: %v", err)
			}
			_, err = ValidateManifest(m, ManifestOptions{})
			if err == nil {
				t.Fatalf("%s: expected validation error", tc.fixture)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("%s: error %q does not mention %q", tc.fixture, err, tc.want)
			}
		})
	}
}

func TestValidateManifest_FirstErrorLocated(t *testing.T) {
	m := Manifest{Title: "x", Tasks: []ManifestTask{
		{Key: "T001", Title: "ok"},
		{Key: "T002", Title: ""},
		{Key: "T002", Title: "dup"},
	}}
	_, err := ValidateManifest(m, ManifestOptions{})
	if err == nil || !strings.Contains(err.Error(), "T002") || !strings.Contains(err.Error(), "title is required") {
		t.Fatalf("want first error on T002 title, got %v", err)
	}
}

func TestValidateManifest_WorkerCheckAndKind(t *testing.T) {
	m := Manifest{Title: "x", Tasks: []ManifestTask{
		{Key: "T001", Title: "a", Worker: "ghost"},
	}}
	_, err := ValidateManifest(m, ManifestOptions{WorkerAllowed: func(name string) bool { return name == "claude" }})
	if err == nil || !strings.Contains(err.Error(), "ghost") {
		t.Fatalf("want worker validation error, got %v", err)
	}
	if _, err := ValidateManifest(m, ManifestOptions{}); err != nil {
		t.Fatalf("nil WorkerAllowed should skip worker validation: %v", err)
	}
	bad := Manifest{Title: "x", Tasks: []ManifestTask{{Key: "T001", Title: "a", Kind: "doc"}}}
	if _, err := ValidateManifest(bad, ManifestOptions{}); err == nil || !strings.Contains(err.Error(), "kind") {
		t.Fatalf("want invalid kind error, got %v", err)
	}
}

func TestValidateManifest_RequiresTitleAndTasks(t *testing.T) {
	if _, err := ValidateManifest(Manifest{}, ManifestOptions{}); err == nil {
		t.Fatal("empty manifest must fail")
	}
	if _, err := ValidateManifest(Manifest{Title: "x"}, ManifestOptions{}); err == nil || !strings.Contains(err.Error(), "tasks") {
		t.Fatalf("missing tasks error = %v", err)
	}
}

func TestParseTasksMarkdown_DraftWithoutDeps(t *testing.T) {
	content, err := os.ReadFile(filepath.Join("testdata", "feature", "tasks.sample.md"))
	if err != nil {
		t.Fatal(err)
	}
	m := ParseTasksMarkdown(string(content))
	if m.Title != "Tasks: Dispatcher MCP & Frontend" {
		t.Errorf("title = %q", m.Title)
	}
	if len(m.Tasks) != 3 {
		t.Fatalf("tasks = %+v, want 3 unchecked rows", m.Tasks)
	}
	keys := []string{m.Tasks[0].Key, m.Tasks[1].Key, m.Tasks[2].Key}
	if keys[0] != "T001" || keys[1] != "T002" || keys[2] != "T004" {
		t.Fatalf("keys = %v", keys)
	}
	if m.Tasks[0].Title != "在 `daemon/internal/plugins/agent/` 固化协议夹具" {
		t.Errorf("T001 title = %q", m.Tasks[0].Title)
	}
	for _, tk := range m.Tasks {
		if len(tk.DependsOn) != 0 {
			t.Errorf("%s must not guess dependencies: %v", tk.Key, tk.DependsOn)
		}
	}
	if _, err := ValidateManifest(m, ManifestOptions{}); err != nil {
		t.Fatalf("draft manifest should validate: %v", err)
	}
}
