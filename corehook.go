package shardpilot

import (
	"context"

	"github.com/shardpilot/shardpilot-go/internal/corehook"
)

func init() {
	corehook.State = func(client any) (uint64, error) {
		return client.(*Client).intakeState()
	}
	corehook.Enqueue = func(client, event any, admission corehook.Admission) (corehook.Receipt, error) {
		return client.(*Client).admit(event.(Event), admission)
	}
	corehook.Close = func(ctx context.Context, client any) error {
		return client.(*Client).shutdown(ctx, true)
	}
}

// intakeState reads the denial generation together with the state it belongs to:
// a denial changes both under lifecycleMu.
func (c *Client) intakeState() (epoch uint64, refusal error) {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	switch {
	case c.closed.Load():
		refusal = ErrClosed
	case c.consentDenied():
		refusal = ErrConsentDenied
	}
	return c.consentEpoch.Load(), refusal
}
