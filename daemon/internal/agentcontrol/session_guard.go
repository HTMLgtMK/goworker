package agentcontrol

import "sync"

// sessionGuards serializes short operations on the same session. The table lock is
// never held while a session operation runs, so unrelated sessions remain independent.
type sessionGuards struct {
	mu     sync.Mutex
	guards map[string]*sessionGuard
}

type sessionGuard struct {
	mu   sync.Mutex
	refs int
}

func (g *sessionGuards) withSession(sessionID string, fn func() error) error {
	g.mu.Lock()
	if g.guards == nil {
		g.guards = make(map[string]*sessionGuard)
	}
	guard := g.guards[sessionID]
	if guard == nil {
		guard = &sessionGuard{}
		g.guards[sessionID] = guard
	}
	guard.refs++
	g.mu.Unlock()
	guard.mu.Lock()
	defer func() {
		guard.mu.Unlock()
		g.mu.Lock()
		guard.refs--
		if guard.refs == 0 {
			delete(g.guards, sessionID)
		}
		g.mu.Unlock()
	}()
	return fn()
}
