package service

import "time"

// sessionCleanupInterval controls how often the daemon checks for abandoned sessions.
func sessionCleanupInterval() time.Duration {
	return 10 * time.Minute
}
