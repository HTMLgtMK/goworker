package task

// DisplayStatus 是服务端根据 Task、Execution 和 Interaction 状态计算的展示属性，
// 不是独立领域状态；客户端只按服务端给出的值渲染，不自行推断流程。
func DisplayStatus(t Task, exec *Execution, pending []Interaction) string {
	switch t.Status {
	case StatusCompleted:
		return "COMPLETED"
	case StatusFailed:
		return "FAILED"
	case StatusCancelled:
		return "CANCELLED"
	}
	if len(pending) > 0 {
		switch pending[0].Type {
		case InteractionApproval:
			return "WAITING_FOR_APPROVAL"
		case InteractionReview:
			return "WAITING_FOR_REVIEW"
		case InteractionUserInput:
			return "WAITING_FOR_INPUT"
		case InteractionSelection:
			return "WAITING_FOR_SELECTION"
		}
	}
	if t.Status == StatusCreated || t.Status == StatusQueued {
		return "PENDING"
	}
	if exec != nil && exec.Status == ExecutionSuspended {
		return "SUSPENDED"
	}
	return "RUNNING"
}
