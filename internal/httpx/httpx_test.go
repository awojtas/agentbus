package httpx

import (
	"net/http"
	"testing"

	"github.com/awojtas/agentbus/wire"
)

func TestQueueFullIsTooManyRequests(t *testing.T) {
	if got := Status(wire.ErrQueueFull); got != http.StatusTooManyRequests {
		t.Fatalf("Status(queue_full) = %d", got)
	}
}
