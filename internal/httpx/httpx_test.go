package httpx

import (
	"net/http"
	"testing"

	"github.com/awojtas/agentbus/v2/wire"
)

func TestQueueFullIsTooManyRequests(t *testing.T) {
	if got := Status(wire.ErrQueueFull); got != http.StatusTooManyRequests {
		t.Fatalf("Status(queue_full) = %d", got)
	}
}

func TestRunawayTrafficStatuses(t *testing.T) {
	for c, want := range map[wire.ErrorCode]int{
		wire.ErrSenderRate:  http.StatusTooManyRequests,
		wire.ErrPairRate:    http.StatusTooManyRequests,
		wire.ErrThreadTurns: http.StatusConflict,
	} {
		if got := Status(c); got != want {
			t.Errorf("Status(%s) = %d, want %d", c, got, want)
		}
	}
}
