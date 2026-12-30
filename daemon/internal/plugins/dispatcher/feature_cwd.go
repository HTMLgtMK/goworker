package dispatcher

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/tinguo/goworker/ai-dispatch"
)

// authorizeManifestCwd 解析并授权 manifest 的 cwd scope：
//   - feature cwd 必须是真实存在的绝对目录，且在 sandbox.allowed_work_dir（若配置）内；
//   - task cwd 必须落在 feature cwd scope 内（解析 symlink 后比较）；
//   - 返回各目录的 canonical 路径，落盘与 worker session 都使用同一份事实。
func (p *DispatcherPlugin) authorizeManifestCwd(m dispatch.Manifest) (dispatch.Manifest, error) {
	if len(m.Cwd) == 0 {
		return dispatch.Manifest{}, fmt.Errorf("manifest: cwd is required")
	}
	out := m
	out.Tasks = append([]dispatch.ManifestTask(nil), m.Tasks...)
	out.Cwd = make([]string, 0, len(m.Cwd))
	for i, raw := range m.Cwd {
		resolved, err := resolveCwdDir(raw)
		if err != nil {
			return dispatch.Manifest{}, fmt.Errorf("manifest: cwd[%d] %q: %w", i, raw, err)
		}
		if err := p.authorizeCwdBoundary(resolved); err != nil {
			return dispatch.Manifest{}, fmt.Errorf("manifest: cwd[%d] %q: %w", i, raw, err)
		}
		out.Cwd = appendUniqueString(out.Cwd, resolved)
	}
	for i, definition := range out.Tasks {
		if len(definition.Cwd) == 0 {
			continue
		}
		scope := make([]string, 0, len(definition.Cwd))
		for j, raw := range definition.Cwd {
			resolved, err := resolveCwdDir(raw)
			if err != nil {
				return dispatch.Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): cwd[%d] %q: %w",
					i, definition.Key, j, raw, err)
			}
			if !resolvedWithinAny(resolved, out.Cwd) {
				return dispatch.Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): cwd %q is outside feature cwd scope",
					i, definition.Key, raw)
			}
			scope = appendUniqueString(scope, resolved)
		}
		out.Tasks[i].Cwd = scope
	}
	return out, nil
}

// defaultManifestCwd 在 manifest 未声明 cwd 时使用 /tmp 作为默认执行域。
func defaultManifestCwd(m dispatch.Manifest) dispatch.Manifest {
	if len(m.Cwd) == 0 {
		m.Cwd = []string{"/tmp"}
	}
	return m
}

func resolveCwdDir(raw string) (string, error) {
	if !filepath.IsAbs(raw) {
		return "", fmt.Errorf("must be an absolute directory path")
	}
	resolved, err := filepath.EvalSymlinks(filepath.Clean(raw))
	if err != nil {
		return "", fmt.Errorf("resolve directory: %w", err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", fmt.Errorf("stat directory: %w", err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("not a directory")
	}
	return resolved, nil
}

// authorizeCwdBoundary 在 sandbox.allowed_work_dir 配置非空时要求目录落在边界内；
// 同时沿用 agent 会话的 tmp workspace 边界。配置为空 = 不限制（现有部署语义）。
func (p *DispatcherPlugin) authorizeCwdBoundary(resolved string) error {
	allowed := ""
	if p.cfg != nil {
		allowed = p.cfg.Sandbox.AllowedWorkDir
	}
	if allowed == "" {
		return nil
	}
	allowedRoot, err := filepath.EvalSymlinks(absPath(allowed))
	if err != nil {
		return fmt.Errorf("sandbox allowed_work_dir %q is invalid: %w", allowed, err)
	}
	if resolvedWithinRoot(resolved, allowedRoot) {
		return nil
	}
	if tmpRoot, err := filepath.EvalSymlinks(tmpDispatchWorkspaceRoot()); err == nil {
		if resolvedWithinRoot(resolved, tmpRoot) {
			return nil
		}
	}
	return fmt.Errorf("outside sandbox allowed_work_dir %q", allowed)
}

func absPath(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		return filepath.Clean(path)
	}
	return abs
}

// tmpDispatchWorkspaceRoot 与 agent 会话默认执行域共享同一根路径。
func tmpDispatchWorkspaceRoot() string {
	root := filepath.Join(os.TempDir(), "goworker-workspaces")
	if uid := os.Getuid(); uid >= 0 {
		root = filepath.Join(root, strconv.Itoa(uid))
	}
	return root
}

func resolvedWithinRoot(path, root string) bool {
	if path == root {
		return true
	}
	prefix := root
	if !strings.HasSuffix(prefix, string(filepath.Separator)) {
		prefix += string(filepath.Separator)
	}
	return strings.HasPrefix(path, prefix)
}

func resolvedWithinAny(path string, roots []string) bool {
	for _, root := range roots {
		if resolvedWithinRoot(path, root) {
			return true
		}
	}
	return false
}

func appendUniqueString(list []string, value string) []string {
	for _, existing := range list {
		if existing == value {
			return list
		}
	}
	return append(list, value)
}
