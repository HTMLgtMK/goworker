package protocol

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
)

func TestCallWriteFailureReportsClosedAndPreservesCause(t *testing.T) {
	local, remote := net.Pipe()
	conn := NewConn(local)
	defer conn.Close()
	if err := remote.Close(); err != nil {
		t.Fatal(err)
	}
	err := conn.Call(context.Background(), "device/call", nil, nil)
	if !errors.Is(err, ErrClosed) || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Call error = %v, want ErrClosed and io.ErrClosedPipe", err)
	}
}

func TestCallMarshalFailureDoesNotReportClosed(t *testing.T) {
	local, remote := net.Pipe()
	conn := NewConn(local)
	defer conn.Close()
	defer remote.Close()
	err := conn.Call(context.Background(), "device/call", make(chan int), nil)
	if err == nil || errors.Is(err, ErrClosed) {
		t.Fatalf("Call error = %v, want marshal error without ErrClosed", err)
	}
}
