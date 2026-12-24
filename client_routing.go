package ferricstore

import (
	"context"
	"errors"
	"fmt"
)

type explicitRoutingExecutor interface {
	doForKey(context.Context, any, ...any) (any, error)
}

// CommandForKey is [Client.Command] with a key that says which node of a
// cluster gets the command. Use it on a cluster for a command this package does
// not know, such as one of a server extension. Without a cluster the key makes
// no difference.
//
//	reply, err := client.CommandForKey(ctx, "order:1001", "MYMODULE.TOTAL", "order:1001")
//
// The key must be a string, bytes or a number.
func (c *Client) CommandForKey(ctx context.Context, key any, args ...any) (any, error) {
	if !isRouteKey(key) {
		return nil, fmt.Errorf("unsupported explicit routing key type %T", key)
	}
	if reservedInternalKey(key) {
		return nil, errReservedInternalKey
	}
	routed, ok := c.exec.(explicitRoutingExecutor)
	if !ok {
		return c.Command(ctx, args...)
	}
	if err := validateCommandArgs(args); err != nil {
		return nil, err
	}
	if name, stateful := connectionStateCommand(args); stateful {
		return nil, fmt.Errorf("%s requires a connection-affine transaction and cannot use CommandForKey", name)
	}
	if err := c.legacyGate.readLock(ctx); err != nil {
		return nil, err
	}
	defer c.legacyGate.readUnlock()
	if c.currentLegacySession() != nil {
		return nil, errors.New("CommandForKey cannot run inside a connection-affine transaction")
	}
	return routed.doForKey(ctx, key, commandArgsForExecutor(c.exec, args)...)
}
