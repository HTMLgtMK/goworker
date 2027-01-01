package workflow

// WorkflowBoard is a read-only projection. It is rebuilt from durable domain
// state and must never be persisted as an independent source of truth.
type WorkflowBoard struct {
	Workflow            Workflow           `json:"workflow"`
	PlanRevision        int64              `json:"plan_revision"`
	Tasks               []BoardTask        `json:"tasks"`
	TaskCounts          map[TaskStatus]int `json:"task_counts"`
	ActiveExecutions    int                `json:"active_executions"`
	PendingInteractions int                `json:"pending_interactions"`
}
type BoardTask struct {
	Task            Task       `json:"task"`
	Dependencies    []string   `json:"dependencies,omitempty"`
	ActiveExecution *Execution `json:"active_execution,omitempty"`
}

func BuildWorkflowBoard(input OrchestrationInput) WorkflowBoard {
	board := WorkflowBoard{Workflow: input.Workflow, PlanRevision: input.Plan.Revision, TaskCounts: map[TaskStatus]int{}}
	tasks := make(map[string]Task, len(input.Tasks))
	for _, task := range input.Tasks {
		tasks[task.ID] = task
		board.TaskCounts[task.Status]++
	}
	executions := make(map[string]Execution)
	for _, execution := range input.Executions {
		if execution.Status.Active() {
			executions[execution.TaskID] = execution
			board.ActiveExecutions++
		}
	}
	for _, spec := range input.Plan.Plan.Tasks {
		task, ok := tasks[spec.ID]
		if !ok {
			continue
		}
		item := BoardTask{Task: task}
		for _, edge := range input.Plan.Plan.Dependencies {
			if edge.TaskID == spec.ID {
				item.Dependencies = append(item.Dependencies, edge.DependsOnTaskID)
			}
		}
		if execution, ok := executions[task.ID]; ok {
			copy := execution
			item.ActiveExecution = &copy
		}
		board.Tasks = append(board.Tasks, item)
	}
	for _, interaction := range input.Interactions {
		if interaction.Status == InteractionPending {
			board.PendingInteractions++
		}
	}
	return board
}
