package stdin

import (
	"fmt"
	"os"
	"strings"
	"sync/atomic"

	"github.com/tinguo/goworker/ai-runtime/hitl"
)

const (
	hitlStyle = "\x1b[1;36m" // 加粗青色
	hitlReset = "\x1b[0m"
)

// hitl 加粗青色：HITL 决策提示的统一样式，与普通 agent 输出区分。
func hitlText(s string) string { return hitlStyle + s + hitlReset }

type hitlPhase int

const (
	phaseDecision    hitlPhase = iota // 读取 a/r/e/p 决策
	phaseNewCmd                       // 等待编辑后的新命令
	phaseInstruction                  // 等待用户指令
)

// HITLConsumer 是 HITL 会话的责任链消费者。
//
// 行编辑由本节点自持（不依赖 LineEditor）：决策行/新命令行/指令行都是
// 简单的单行输入，不需要历史与光标移动，因此不复用 editor 的完整能力。
// 编辑键（字符/Enter/Backspace）在有活跃读行会话时消费，其余事件
// （含取消键 KeyEsc/KeyCtrlC）一律放行给栈底 keyWatcher。
type HITLConsumer struct {
	keyCh     chan KeyEvent   // dispatch 投递的编辑按键
	cancelCh  <-chan struct{} // 只服务本模态消费者的取消信号
	active    atomic.Bool     // 是否有活跃的 readLine 会话
	writer    func(string)    // 提示输出（前端 Write）
	rawWriter func(string)    // 行内重绘/换行输出（前端串行化写终端；nil = 直接写 stderr）
	phase     hitlPhase
}

// NewHITLConsumer 创建 HITL 会话消费者。
// cancelCh 只服务本消费者的 readLine，不再与 LineEditor 共享。
func NewHITLConsumer(cancelCh <-chan struct{}, writer func(string)) *HITLConsumer {
	return &HITLConsumer{
		keyCh:    make(chan KeyEvent, 64),
		cancelCh: cancelCh,
		writer:   writer,
	}
}

// SetRawWriter serializes incremental modal output with the frontend terminal lock.
func (c *HITLConsumer) SetRawWriter(fn func(string)) { c.rawWriter = fn }

// Consume 实现 Consumer：活跃的模态会话独占所有编辑键；取消键仍放行给 keyWatcher。
func (c *HITLConsumer) Consume(ev KeyEvent) bool {
	switch ev.Type {
	case KeyChar, KeyEnter, KeyBackspace:
		if c.active.Load() {
			c.keyCh <- ev
			return true
		}
	case KeyDelete, KeyTab, KeyShiftTab, KeyArrowUp, KeyArrowDown, KeyArrowLeft, KeyArrowRight:
		// 模态期间不把光标/补全/删除键放给下层 LineEditor。
		if c.active.Load() {
			return true
		}
	}
	return false
}

// Run 执行完整 HITL 会话并返回决策。
// 阻塞直到用户给出决策或取消输入。canceled=true 表示用户按 Esc/Ctrl+C 中止，
// 调用方（前端 decide）据此取消整个 agent 执行。
func (c *HITLConsumer) Run(req *hitl.InterruptRequest) (decision hitl.Decision, canceled bool) {
	c.phase = phaseDecision
	// 结构化决策链路带出风险等级：有则渲染 [high] 标签，老字段为空时不显示（兼容）。
	riskTag := ""
	if req.RiskLevel != "" {
		riskTag = " [" + req.RiskLevel + "]"
	}
	c.writer("\n" + hitlText("⚠ "+req.Command+riskTag+" ("+req.RiskReason+")") + "\n")

	canAlways := req.AllowAlways || req.AllowAlwaysKey != ""
	decisionPrompt := hitlText("[a]pprove, [e]dit, [r]eject, res[p]ond [a]: ")
	if canAlways {
		decisionPrompt = hitlText("[a]pprove, [A]lways, [e]dit, [r]eject, res[p]ond [a]: ")
	}
	c.writer(decisionPrompt + " ")

	line, canceled := c.readLine(decisionPrompt + " ")
	if canceled {
		return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}, true
	}
	line = strings.TrimSpace(line)

	switch {
	case line == "" || line == "a" || line == "approve":
		return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionApprove}, false

	case line == "A" || strings.EqualFold(line, "always"):
		// 能力缺失时降级为一次性批准而非拒绝：用户敲的是"放行"意图，
		// 且 prompt 没展示 [A]lways 时的输入多半是大小写误敲。
		if canAlways {
			return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionApproveAlways}, false
		}
		return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionApprove}, false

	case line == "r" || line == "reject":
		return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}, false

	case line == "e" || line == "edit":
		c.phase = phaseNewCmd
		editPrompt := hitlText("  New command: ")
		c.writer(editPrompt)
		edited, canceled := c.readLine(editPrompt)
		if canceled {
			return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}, true
		}
		return hitl.Decision{
			InterruptID: req.ID,
			Type:        hitl.DecisionEdit,
			Command:     strings.TrimSpace(edited),
		}, false

	case line == "p" || line == "respond":
		c.phase = phaseInstruction
		respPrompt := hitlText("  Your instruction: ")
		c.writer(respPrompt)
		msg, canceled := c.readLine(respPrompt)
		if canceled {
			return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}, true
		}
		return hitl.Decision{
			InterruptID: req.ID,
			Type:        hitl.DecisionRespond,
			Message:     strings.TrimSpace(msg),
		}, false

	default:
		return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}, false
	}
}

// readLine 读取一行输入：字符累积、Backspace 删除、Enter 提交。
// prompt 含 ANSI 样式，用于回显定位；输入始终追加到末尾，光标无需移动。
func (c *HITLConsumer) readLine(prompt string) (line string, canceled bool) {
	c.active.Store(true)
	defer c.active.Store(false)

	// 残留取消信号由前端在 beginModal/endModal 时清理；这里不再丢弃，
	// 否则模态刚打开、readLine 尚未进入时按下的 Esc 会丢失。
	var buf []rune
	for {
		select {
		case ev := <-c.keyCh:
			switch ev.Type {
			case KeyEnter:
				c.raw(rawNL)
				return string(buf), false

			case KeyBackspace:
				if len(buf) > 0 {
					buf = buf[:len(buf)-1]
					c.redraw(prompt, buf)
				}

			case KeyChar:
				buf = append(buf, ev.Rune)
				c.redraw(prompt, buf)
			}

		case <-c.cancelCh:
			return "", true
		}
	}
}

// redraw 重画当前输入行：回到行首 → prompt + 已输入内容 → 清行尾。
func (c *HITLConsumer) redraw(prompt string, buf []rune) {
	c.raw(fmt.Sprintf("\r%s%s\033[K", prompt, string(buf)))
}

// raw 写入行内控制序列；前端注入 rawWriter 时经终端锁串行化。
func (c *HITLConsumer) raw(s string) {
	if c.rawWriter != nil {
		c.rawWriter(s)
		return
	}
	fmt.Fprint(os.Stderr, s)
}

// DrainInput 清空 keyCh 中积压的按键事件。
// 用于 HITL 会话结束后清掉用户已敲但未消费的残留输入。
func (c *HITLConsumer) DrainInput() {
	for {
		select {
		case <-c.keyCh:
		default:
			return
		}
	}
}
