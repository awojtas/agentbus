package client

import (
	"errors"
	"syscall"
)

// wsaeconnrefused is Winsock's refusal, which syscall.ECONNREFUSED doesn't match on Windows.
const wsaeconnrefused = syscall.Errno(10061)

func refusedOS(err error) bool { return errors.Is(err, wsaeconnrefused) }
