package task

import "testing"

func TestDisplayStatusFromTaskExecutionAndInteractions(t *testing.T) {
	suspended := &Execution{ID: "exec_1", Status: ExecutionSuspended}
	running := &Execution{ID: "exec_1", Status: ExecutionRunning}
	cases := []struct {
		name    string
		task    Task
		exec    *Execution
		pending []Interaction
		want    string
	}{
		{"created", Task{Status: StatusCreated}, nil, nil, "PENDING"},
		{"queued", Task{Status: StatusQueued}, nil, nil, "PENDING"},
		{"running", Task{Status: StatusRunning}, running, nil, "RUNNING"},
		{"suspended", Task{Status: StatusRunning}, suspended, nil, "SUSPENDED"},
		{"review", Task{Status: StatusRunning}, suspended, []Interaction{{Type: InteractionReview}}, "WAITING_FOR_REVIEW"},
		{"approval", Task{Status: StatusRunning}, suspended, []Interaction{{Type: InteractionApproval}}, "WAITING_FOR_APPROVAL"},
		{"input", Task{Status: StatusRunning}, suspended, []Interaction{{Type: InteractionUserInput}}, "WAITING_FOR_INPUT"},
		{"selection", Task{Status: StatusRunning}, suspended, []Interaction{{Type: InteractionSelection}}, "WAITING_FOR_SELECTION"},
		{"completed", Task{Status: StatusCompleted}, running, nil, "COMPLETED"},
		{"failed", Task{Status: StatusFailed}, nil, nil, "FAILED"},
		{"cancelled", Task{Status: StatusCancelled}, nil, nil, "CANCELLED"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DisplayStatus(tc.task, tc.exec, tc.pending); got != tc.want {
				t.Fatalf("DisplayStatus = %q, want %q", got, tc.want)
			}
		})
	}
}
