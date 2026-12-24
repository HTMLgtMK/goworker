//go:build unix

package memory

import "syscall"

const instructionContextNonblock = syscall.O_NONBLOCK
