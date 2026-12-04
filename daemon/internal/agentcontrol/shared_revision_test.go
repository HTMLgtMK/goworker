package agentcontrol

import (
	"errors"
	"testing"

	"github.com/tinguo/goworker/ai-runtime/session"
)

func TestSharedControllersRevisionConflict(t *testing.T) {
	store, err := session.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	service, runtime := newSecurityTestService(t, "shared", store, nil)
	initial, err := service.GetSecurityState(runtime.ID, "a")
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, client := range []string{"a", "b"} {
		go func() {
			<-start
			_, err := service.SetApprovalModeAtRevision(runtime.ID, client, initial.Revision, session.ApprovalModeAuto)
			results <- err
		}()
	}
	close(start)
	var successes, conflicts int
	for range 2 {
		switch err := <-results; {
		case err == nil:
			successes++
		case errors.Is(err, session.ErrSecurityRevisionConflict):
			conflicts++
		default:
			t.Fatalf("unexpected update error: %v", err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("successes=%d conflicts=%d, want 1 each", successes, conflicts)
	}
	state, err := service.GetSecurityState(runtime.ID, "b")
	if err != nil || state.Revision != initial.Revision+1 || state.ApprovalMode != session.ApprovalModeAuto {
		t.Fatalf("final security state = %+v, err=%v", state, err)
	}
}
