package dispatcher

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

func writeCwdManifest(t *testing.T, raw string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "manifest.json")
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func resolveDirForTest(t *testing.T, path string) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	return resolved
}

func TestFeatureImportGeneralTaskUsesExplicitCwdNotProcessCwd(t *testing.T) {
	p, hub := newTestPlugin(t)
	scope := t.TempDir()
	work := filepath.Join(scope, "work")
	if err := os.MkdirAll(work, 0o700); err != nil {
		t.Fatal(err)
	}
	path := writeCwdManifest(t, fmt.Sprintf(
		`{"title":"general cwd","cwd":[%q],"tasks":[{"key":"T001","title":"do work","worker":"fake","kind":"general","review":false}]}`,
		scope))
	t.Chdir("/")

	out := runCmd(t, p, hub, "/orchestration", "import", path, "--confirm", "--request-key", "cwd-1")
	if !strings.Contains(out, "已创建") {
		t.Fatalf("import output = %q", out)
	}
	resolvedScope := resolveDirForTest(t, scope)
	feature := p.featureStore.List()[0]
	if len(feature.Cwd) != 1 || feature.Cwd[0] != resolvedScope {
		t.Fatalf("feature cwd = %v, want [%s]", feature.Cwd, resolvedScope)
	}
	if len(feature.Manifest) != 1 || feature.Manifest[0].Repo != resolvedScope || len(feature.Manifest[0].Cwd) != 1 || feature.Manifest[0].Cwd[0] != resolvedScope {
		t.Fatalf("feature task definition = %+v", feature.Manifest)
	}
	children := p.store.List()
	if len(children) != 1 {
		t.Fatalf("children = %d, want 1", len(children))
	}
	if children[0].Repo != resolvedScope || len(children[0].Cwd) != 1 || children[0].Cwd[0] != resolvedScope {
		t.Fatalf("imported general task repo/cwd = %q / %v, want %s (not process cwd /)", children[0].Repo, children[0].Cwd, resolvedScope)
	}
}

func TestFeatureImportTaskCwdCanNarrowButNotEscapeFeatureScope(t *testing.T) {
	p, hub := newTestPlugin(t)
	scope := t.TempDir()
	sub := filepath.Join(scope, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	okPath := writeCwdManifest(t, fmt.Sprintf(
		`{"title":"narrow","cwd":[%q],"tasks":[{"key":"T001","title":"in scope","worker":"fake","kind":"general","cwd":[%q],"review":false}]}`,
		scope, sub))
	out := runCmd(t, p, hub, "/orchestration", "import", okPath, "--confirm", "--request-key", "cwd-narrow")
	if !strings.Contains(out, "已创建") {
		t.Fatalf("in-scope import output = %q", out)
	}
	resolvedSub := resolveDirForTest(t, sub)
	tk := p.store.List()[0]
	if tk.Repo != resolvedSub || len(tk.Cwd) != 1 || tk.Cwd[0] != resolvedSub {
		t.Fatalf("task repo/cwd = %q / %v, want %s", tk.Repo, tk.Cwd, resolvedSub)
	}

	other := t.TempDir()
	outsidePath := writeCwdManifest(t, fmt.Sprintf(
		`{"title":"escape","cwd":[%q],"tasks":[{"key":"T001","title":"outside","worker":"fake","kind":"general","cwd":[%q]}]}`,
		scope, other))
	out = runCmd(t, p, hub, "/orchestration", "import", outsidePath, "--confirm")
	if !strings.Contains(out, "outside feature cwd scope") {
		t.Fatalf("outside import output = %q", out)
	}
	if len(p.featureStore.List()) != 1 || len(p.store.List()) != 1 {
		t.Fatalf("outside import persisted records: features=%d tasks=%d", len(p.featureStore.List()), len(p.store.List()))
	}
}

func TestFeatureImportRejectsSymlinkEscapeFromFeatureScope(t *testing.T) {
	p, hub := newTestPlugin(t)
	scope := t.TempDir()
	outside := t.TempDir()
	link := filepath.Join(scope, "link")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	path := writeCwdManifest(t, fmt.Sprintf(
		`{"title":"symlink escape","cwd":[%q],"tasks":[{"key":"T001","title":"outside via link","worker":"fake","kind":"general","cwd":[%q]}]}`,
		scope, link))
	out := runCmd(t, p, hub, "/orchestration", "import", path, "--confirm")
	if !strings.Contains(out, "outside feature cwd scope") {
		t.Fatalf("symlink escape output = %q", out)
	}
	if len(p.featureStore.List()) != 0 || len(p.store.List()) != 0 {
		t.Fatal("symlink escape persisted records")
	}
}

func TestFeatureImportCwdRequiresSandboxAuthorizationWhenConfiguredBoundary(t *testing.T) {
	p, hub := newTestPlugin(t)
	boundary := t.TempDir()
	p.cfg.Sandbox.AllowedWorkDir = boundary
	outside := t.TempDir()

	rejected := writeCwdManifest(t, fmt.Sprintf(
		`{"title":"unauthorized","cwd":[%q],"tasks":[{"key":"T001","title":"no","worker":"fake","kind":"general"}]}`,
		outside))
	out := runCmd(t, p, hub, "/orchestration", "import", rejected, "--confirm")
	if !strings.Contains(out, "outside sandbox allowed_work_dir") {
		t.Fatalf("unauthorized cwd output = %q", out)
	}
	if len(p.featureStore.List()) != 0 || len(p.store.List()) != 0 {
		t.Fatal("unauthorized import persisted records")
	}

	inside := writeCwdManifest(t, fmt.Sprintf(
		`{"title":"authorized","cwd":[%q],"tasks":[{"key":"T001","title":"yes","worker":"fake","kind":"general","review":false}]}`,
		boundary))
	out = runCmd(t, p, hub, "/orchestration", "import", inside, "--confirm")
	if !strings.Contains(out, "已创建") {
		t.Fatalf("authorized cwd output = %q", out)
	}
	feature := p.featureStore.List()[0]
	if len(feature.Cwd) != 1 || feature.Cwd[0] != resolveDirForTest(t, boundary) {
		t.Fatalf("authorized feature cwd = %v", feature.Cwd)
	}
	if got := p.store.List()[0]; got.Kind != task.KindGeneral || got.Repo != resolveDirForTest(t, boundary) {
		t.Fatalf("authorized child = %+v", got)
	}
}

func TestFeatureImportDefaultsMissingCwdToTmp(t *testing.T) {
	p, hub := newTestPlugin(t)
	tool := toolByName(t, hub, "feature_import")
	const raw = `{"title":"default cwd","tasks":[{"key":"T001","title":"general","worker":"fake","kind":"general","review":false}]}`
	if _, err := callAgentTool(t, tool, map[string]any{"manifest": json.RawMessage(raw), "request_key": "default-cwd"}); err != nil {
		t.Fatalf("import without cwd: %v", err)
	}
	resolvedTmp := resolveDirForTest(t, "/tmp")
	feature := p.featureStore.List()[0]
	if len(feature.Cwd) != 1 || feature.Cwd[0] != resolvedTmp {
		t.Fatalf("default feature cwd = %v, want [%s]", feature.Cwd, resolvedTmp)
	}
	children := p.store.List()
	if len(children) != 1 || children[0].Repo != resolvedTmp {
		t.Fatalf("default task repo/cwd = %q / %v, want %s", children[0].Repo, children[0].Cwd, resolvedTmp)
	}
}
