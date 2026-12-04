package hosttools

import (
	"context"
	"fmt"
	"os/exec"
	"syscall"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

// DefaultBashTool creates the runtime's local shell implementation.
func DefaultBashTool(cfg *sandbox.Config) core.Tool {
	return core.Tool{
		Name:        "bash",
		Description: "Execute a shell command. Returns stdout + stderr.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"command": map[string]any{"type": "string", "description": "shell command"},
				"timeout": map[string]any{"type": "number", "description": "timeout in seconds"},
			},
			"required": []string{"command"},
		},
		// Sandbox decisions happen in the agent middleware before Execute runs.
		Execute: newBashExecute(cfg),
	}
}

func newBashExecute(cfg *sandbox.Config) func(context.Context, map[string]any) (string, error) {
	return func(ctx context.Context, args map[string]any) (string, error) {
		cmdStr, _ := args["command"].(string)
		if cmdStr == "" {
			return "", fmt.Errorf("bash: empty command")
		}
		timeout := 30
		if seconds, ok := args["timeout"].(float64); ok {
			timeout = int(seconds)
		}
		ctx, cancel := context.WithTimeout(ctx, time.Duration(timeout)*time.Second)
		defer cancel()

		cmd := exec.CommandContext(ctx, "bash", "-c", cmdStr)
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		go func() {
			<-ctx.Done()
			if cmd.Process != nil {
				syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			}
		}()
		if cfg != nil && cfg.AllowedWorkDir != "" {
			cmd.Dir = cfg.AllowedWorkDir
		}
		output, err := cmd.CombinedOutput()
		if err != nil {
			if ctx.Err() == context.DeadlineExceeded {
				return string(output) + "\n[timed out]", nil
			}
			return string(output) + "\n" + err.Error(), nil
		}
		return string(output), nil
	}
}
