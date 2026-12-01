package agentcontrol

import "context"

type cliSecurityClientIDKey struct{}

// WithCLISecurityClientID carries the local frontend identity without marking it as an ACP prompt.
func WithCLISecurityClientID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, cliSecurityClientIDKey{}, id)
}

// CLISecurityClientIDFromCtx returns the locally supplied security-control identity.
func CLISecurityClientIDFromCtx(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(cliSecurityClientIDKey{}).(string)
	return id
}
