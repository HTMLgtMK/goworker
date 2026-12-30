package task

import (
	"errors"
	"strings"
	"testing"
)

func newInteraction(taskID, executionID string, kind InteractionType) Interaction {
	return NewInteraction(taskID, executionID, kind)
}

func TestInteractionTypesAndStatuses(t *testing.T) {
	for _, kind := range []InteractionType{InteractionApproval, InteractionReview, InteractionUserInput, InteractionSelection} {
		if !ValidInteractionType(kind) {
			t.Errorf("valid interaction type %q rejected", kind)
		}
	}
	if ValidInteractionType("other") {
		t.Fatal("unknown interaction type accepted")
	}
	for _, status := range []InteractionStatus{InteractionPending} {
		if status.Terminal() {
			t.Errorf("pending must not be terminal")
		}
	}
	for _, status := range []InteractionStatus{InteractionResolved, InteractionRejected, InteractionExpired, InteractionCancelled} {
		if !status.Terminal() {
			t.Errorf("%q must be terminal", status)
		}
	}
}

func TestInteraction_SettleResolvedAndIdempotentReplay(t *testing.T) {
	it := newInteraction("task_1", "exec_1", InteractionReview)
	if it.Status != InteractionPending || it.Version != 1 {
		t.Fatalf("new interaction = %+v", it)
	}
	settled, err := it.Settle(InteractionResolved, []byte(`{"approved":true}`), "req-1")
	if err != nil || !settled {
		t.Fatalf("Settle: settled=%v err=%v", settled, err)
	}
	if it.Status != InteractionResolved || string(it.Response) != `{"approved":true}` || it.ResolvedAt.IsZero() || it.Version != 2 {
		t.Fatalf("settled interaction = %+v", it)
	}
	// 同一请求标识重放：幂等成功，不再写入
	settled, err = it.Settle(InteractionResolved, []byte(`{"approved":true}`), "req-1")
	if err != nil || settled {
		t.Fatalf("idempotent replay: settled=%v err=%v", settled, err)
	}
	if it.Version != 2 {
		t.Fatalf("idempotent replay bumped version: %d", it.Version)
	}
	// 另一个请求试图覆盖：冲突
	if _, err := it.Settle(InteractionResolved, []byte(`{"approved":false}`), "req-2"); !errors.Is(err, ErrInteractionTerminal) {
		t.Fatalf("second settle = %v, want ErrInteractionTerminal", err)
	}
	if _, err := it.Settle(InteractionRejected, nil, "req-3"); !errors.Is(err, ErrInteractionTerminal) {
		t.Fatalf("conflicting outcome = %v, want ErrInteractionTerminal", err)
	}
}

func TestInteraction_SettleRejectedExpiredCancelled(t *testing.T) {
	for _, target := range []InteractionStatus{InteractionRejected, InteractionExpired, InteractionCancelled} {
		it := newInteraction("task_1", "exec_1", InteractionApproval)
		settled, err := it.Settle(target, nil, "")
		if err != nil || !settled {
			t.Fatalf("Settle(%s): settled=%v err=%v", target, settled, err)
		}
		if it.Status != target || it.ResolvedAt.IsZero() {
			t.Fatalf("interaction = %+v", it)
		}
		// 空请求标识不能幂等重放：终态只能被成功处理一次
		if _, err := it.Settle(target, nil, ""); !errors.Is(err, ErrInteractionTerminal) {
			t.Fatalf("second settle %s = %v", target, err)
		}
	}
}

func TestInteraction_InvalidSettleTargetRejected(t *testing.T) {
	it := newInteraction("task_1", "exec_1", InteractionReview)
	if _, err := it.Settle(InteractionPending, nil, "req"); err == nil {
		t.Fatal("settling to pending must fail")
	}
	if _, err := it.Settle("unknown", nil, "req"); err == nil {
		t.Fatal("settling to unknown status must fail")
	}
	if it.Status != InteractionPending || it.Version != 1 {
		t.Fatalf("failed settle mutated interaction: %+v", it)
	}
}

func TestInteraction_TerminalDoesNotDetermineTaskStatus(t *testing.T) {
	// Interaction 终态只是交互层结论：Task 状态由业务策略决策。
	it := newInteraction("task_1", "exec_1", InteractionApproval)
	if _, err := it.Settle(InteractionRejected, nil, "req"); err != nil {
		t.Fatal(err)
	}
	tk := &Task{ID: "task_1", Status: StatusRunning}
	if tk.Status != StatusRunning {
		t.Fatalf("task status = %s, want running", tk.Status)
	}
	if string(it.Status) == string(tk.Status) {
		t.Fatal("interaction status must be independent from task status vocabulary")
	}
}

func TestInteraction_SinglePendingBlockingRule(t *testing.T) {
	pending := []Interaction{newInteraction("task_1", "exec_1", InteractionReview)}
	if err := VerifySinglePendingInteraction(pending); err != nil {
		t.Fatalf("single pending should be allowed: %v", err)
	}
	if err := VerifySinglePendingInteraction(nil); err != nil {
		t.Fatalf("no pending should be allowed: %v", err)
	}
	second := newInteraction("task_1", "exec_1", InteractionApproval)
	pending = append(pending, second)
	err := VerifySinglePendingInteraction(pending)
	if err == nil || !strings.Contains(err.Error(), "exec_1") {
		t.Fatalf("two pending for one execution = %v, want rejection naming execution", err)
	}
	resolved := pending[0]
	resolved.Status = InteractionResolved
	if err := VerifySinglePendingInteraction([]Interaction{resolved, second}); err != nil {
		t.Fatalf("settled interaction should not block new one: %v", err)
	}
}
