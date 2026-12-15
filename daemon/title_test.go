package daemon

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v2/wire"
)

// A title over wire.MaxName is refused, whether it came from --title or AGENTBUS_TITLE, since the
// daemon can't tell which.
func TestRegistrationBoundsTitle(t *testing.T) {
	h := start(t)
	for name, title := range map[string]string{"empty title": "", "long title": strings.Repeat("t", wire.MaxName+1)} {
		_, err := h.cl.Register(context.Background(), wire.Registration{ID: "x", Title: title, Harness: wire.HarnessOther})
		var we *wire.Error
		if !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := h.cl.Register(context.Background(), wire.Registration{ID: "x", Title: strings.Repeat("t", wire.MaxName), Harness: wire.HarnessOther}); err != nil {
		t.Errorf("a title of wire.MaxName bytes: %v", err)
	}
}
