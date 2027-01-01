package workflow

import "testing"

func TestBuildWorkflowBoardIsProjection(t *testing.T) {
	input := OrchestrationInput{Workflow: Workflow{ID: "wf", Status: WorkflowWaiting}, Plan: PlanRevision{Revision: 3, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}, {ID: "b"}}, Dependencies: []TaskDependency{{TaskID: "b", DependsOnTaskID: "a"}}}}, Tasks: []Task{{ID: "a", Status: TaskCompleted}, {ID: "b", Status: TaskInProgress}}, Executions: []Execution{{ID: "e", TaskID: "b", Status: ExecutionRunning}}, Interactions: []Interaction{{ID: "i", Status: InteractionPending}}}
	board := BuildWorkflowBoard(input)
	if board.PlanRevision != 3 || board.ActiveExecutions != 1 || board.PendingInteractions != 1 {
		t.Fatalf("unexpected projection: %+v", board)
	}
	if board.TaskCounts[TaskCompleted] != 1 || board.TaskCounts[TaskInProgress] != 1 {
		t.Fatalf("unexpected task counts: %+v", board.TaskCounts)
	}
	if len(board.Tasks) != 2 || len(board.Tasks[1].Dependencies) != 1 || board.Tasks[1].ActiveExecution == nil {
		t.Fatalf("unexpected task projections: %+v", board.Tasks)
	}
	if input.Workflow.Status != WorkflowWaiting {
		t.Fatal("board projection mutated source workflow")
	}
}
