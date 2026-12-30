package workflow

import "context"

// WorkflowUnitOfWork is the transaction boundary for workflow commands.
// Implementations must commit all writes performed through WorkflowTx together,
// or roll all of them back when the callback or commit fails. Implementations
// may retry the callback after a transient database serialization/deadlock error;
// callbacks must therefore perform no external side effects.
//
// A transaction is scoped to one workflow. Cross-workflow transactions are not
// supported by this contract.
type WorkflowUnitOfWork interface {
	WithinWorkflowTransaction(ctx context.Context, workflowID string, fn func(WorkflowTx) error) error
}

// WorkflowTx exposes only operations that participate in the current durable
// transaction. Domain repositories must not commit independently.
type WorkflowTx interface {
	LoadPlanState(ctx context.Context) (PlanState, error)
	FindPlanRevisionByCreator(ctx context.Context, creatorKey string) (PlanRevision, bool, error)

	// CommitPlanRevision compares the current revision and all guarded task
	// versions, appends the immutable revision, and advances Workflow's current
	// plan revision. It does not commit the surrounding transaction.
	CommitPlanRevision(
		ctx context.Context,
		expectedRevision int64,
		expectedTaskVersions map[string]int64,
		revision PlanRevision,
	) error

	// AppendWorkflowEvents appends events to the same transaction as aggregate
	// changes. The implementation assigns monotonically increasing per-workflow
	// sequence numbers and rejects duplicate event IDs.
	AppendWorkflowEvents(ctx context.Context, events ...WorkflowEvent) error
}
