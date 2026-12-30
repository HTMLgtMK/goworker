package task

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// InteractionType 交互类型：Dispatcher 不感知具体类型，只处理统一 Suspend/Resume 语义。
type InteractionType string

const (
	InteractionApproval  InteractionType = "approval"
	InteractionReview    InteractionType = "review"
	InteractionUserInput InteractionType = "user_input"
	InteractionSelection InteractionType = "selection"
)

// ValidInteractionType 报告交互类型是否为第一阶段支持的类型。
func ValidInteractionType(t InteractionType) bool {
	switch t {
	case InteractionApproval, InteractionReview, InteractionUserInput, InteractionSelection:
		return true
	default:
		return false
	}
}

// InteractionStatus 交互请求状态。
type InteractionStatus string

const (
	InteractionPending   InteractionStatus = "pending"
	InteractionResolved  InteractionStatus = "resolved"
	InteractionRejected  InteractionStatus = "rejected"
	InteractionExpired   InteractionStatus = "expired"
	InteractionCancelled InteractionStatus = "cancelled"
)

// Terminal 终态不再迁移。
func (s InteractionStatus) Terminal() bool { return s != InteractionPending }

// ValidInteractionSettleTarget 报告目标状态是否是合法的非 PENDING 终态。
func ValidInteractionSettleTarget(s InteractionStatus) bool {
	switch s {
	case InteractionResolved, InteractionRejected, InteractionExpired, InteractionCancelled:
		return true
	default:
		return false
	}
}

// ErrInteractionTerminal 同一个 Interaction 只能被成功处理一次。
var ErrInteractionTerminal = errors.New("interaction: already settled")

// ErrInteractionVersion Conflict 状态版本冲突（并发覆盖）。
var ErrInteractionVersionConflict = errors.New("interaction: version conflict")

// ErrTooManyPendingInteractions 同一 Execution 只允许一个阻塞性 PENDING Interaction。
var ErrTooManyPendingInteractions = errors.New("interaction: execution already has a pending interaction")

// Interaction 是一次等待外部参与的交互请求。
type Interaction struct {
	ID          string            `json:"id"`
	TaskID      string            `json:"task_id"`
	ExecutionID string            `json:"execution_id"`
	Type        InteractionType   `json:"type"`
	Status      InteractionStatus `json:"status"`
	RequestedBy string            `json:"requested_by,omitempty"`
	Assignee    string            `json:"assignee,omitempty"`
	Payload     json.RawMessage   `json:"payload,omitempty"`
	Response    json.RawMessage   `json:"response,omitempty"`
	RequestID   string            `json:"request_id,omitempty"`
	Version     int               `json:"version,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	ResolvedAt  time.Time         `json:"resolved_at,omitempty"`
}

// NewInteractionID 生成 int_<16hex>。
func NewInteractionID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("interaction: rand: " + err.Error())
	}
	return "int_" + hex.EncodeToString(b[:])
}

// NewInteraction 创建一个 PENDING 交互请求。
func NewInteraction(taskID, executionID string, kind InteractionType) Interaction {
	now := time.Now()
	return Interaction{
		ID:          NewInteractionID(),
		TaskID:      taskID,
		ExecutionID: executionID,
		Type:        kind,
		Status:      InteractionPending,
		Version:     1,
		CreatedAt:   now,
	}
}

// Clone 深拷贝 payload/response，避免调用方修改影响 store 内部状态。
func (i Interaction) Clone() Interaction {
	i.Payload = append(json.RawMessage(nil), i.Payload...)
	i.Response = append(json.RawMessage(nil), i.Response...)
	return i
}

// Settle 把 PENDING 交互迁移到目标终态。
//
// 返回值 settled 区分首次处理（true）与同一请求标识的幂等重放（false, nil）。
// 终态只能被成功处理一次：不同请求标识或不同结论均返回 ErrInteractionTerminal。
func (i *Interaction) Settle(target InteractionStatus, response json.RawMessage, requestID string) (bool, error) {
	if !ValidInteractionSettleTarget(target) {
		return false, fmt.Errorf("interaction: invalid settle target %q", target)
	}
	if i.Status.Terminal() {
		if requestID != "" && i.RequestID == requestID && i.Status == target {
			return false, nil
		}
		return false, fmt.Errorf("%w: %s", ErrInteractionTerminal, i.Status)
	}
	i.Status = target
	i.Response = append(json.RawMessage(nil), response...)
	if requestID != "" {
		i.RequestID = requestID
	}
	i.ResolvedAt = time.Now()
	if i.Version == 0 {
		i.Version = 1
	}
	i.Version++
	return true, nil
}

// VerifySinglePendingInteraction 实施第一阶段的保守并发规则：
// 同一 Execution 默认只允许一个阻塞性 Interaction 处于 PENDING。
func VerifySinglePendingInteraction(pending []Interaction) error {
	seen := make(map[string]string, len(pending))
	for _, item := range pending {
		if item.Status != InteractionPending {
			continue
		}
		if prev, ok := seen[item.ExecutionID]; ok {
			return fmt.Errorf("%w: execution %s has pending interactions %s and %s",
				ErrTooManyPendingInteractions, item.ExecutionID, prev, item.ID)
		}
		seen[item.ExecutionID] = item.ID
	}
	return nil
}
