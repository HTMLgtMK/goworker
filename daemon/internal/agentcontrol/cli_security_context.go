package agentcontrol

import "context"

type cliSecurityClientIDKey struct{}
type securityClientIDKey struct{}

// WithSecurityClientID carries the real connection identity for session security commands.
func WithSecurityClientID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, securityClientIDKey{}, id)
}

// SecurityClientIDFromCtx returns the actual connection identity, not a request binding ID.
func SecurityClientIDFromCtx(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(securityClientIDKey{}).(string)
	return id
}

// WithCLISecurityClientID carries the local frontend identity without marking it as an ACP prompt.
func WithCLISecurityClientID(ctx context.Context, id string) context.Context {
	return WithSecurityClientID(context.WithValue(ctx, cliSecurityClientIDKey{}, id), id)
}

// CLISecurityClientIDFromCtx returns the locally supplied security-control identity.
func CLISecurityClientIDFromCtx(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(cliSecurityClientIDKey{}).(string)
	return id
}
