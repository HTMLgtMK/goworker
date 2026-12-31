package httpapi

import (
	"net/http/httptest"
	"testing"

	"github.com/tinguo/goworker/ai-dispatch/workflow"
)

func TestWriteStoreErrorMapsDomainConflictsTo409(t *testing.T) {
	for _, err := range []error{
		workflow.ErrWorkflowVersionConflict,
		workflow.ErrPlanRevisionConflict,
		workflow.ErrInteractionAlreadyResolved,
		workflow.ErrTaskHasPendingInteraction,
		workflow.ErrInvalidStateTransition,
	} {
		recorder := httptest.NewRecorder()
		writeStoreError(recorder, err)
		if recorder.Code != 409 {
			t.Errorf("%v mapped to %d, want 409", err, recorder.Code)
		}
	}
}

func TestWriteStoreErrorMapsMissingEntitiesTo404(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeStoreError(recorder, workflow.ErrWorkflowNotFound)
	if recorder.Code != 404 {
		t.Fatalf("not-found error mapped to %d, want 404", recorder.Code)
	}
}
