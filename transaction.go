package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
)

// Transaction queues key-value commands and runs them as one step with Exec, so
// that no other client sees half of the change. Get one from
// [Client.Transaction]. It owns a connection of its own state until Exec or
// Discard, so always end it, best with a deferred Discard.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows. Flow
// commands, streams, probabilistic structures, blocking list commands and
// pub/sub are not allowed inside.
type Transaction struct {
	session  commandSession
	done     chan struct{}
	once     sync.Once
	opMu     contextMutex
	stateMu  sync.Mutex
	closed   bool
	closeErr error
}

// Watch makes the next transaction fail when one of the keys changes before it
// runs, for a read-check-write that must not overwrite somebody else's change.
// Exec then returns a nil slice: read again and repeat.
//
//	const balance = "{account:7}:balance"
//	if err := client.Watch(ctx, balance); err != nil {
//		return err
//	}
//	value, err := client.Command(ctx, "GET", balance)
//	if err != nil {
//		return err
//	}
//	tx, err := client.Transaction(ctx)
//	if err != nil {
//		return err
//	}
//	defer tx.Discard(ctx)
//	if string(value.([]byte)) == "100" {
//		_, _ = tx.Command(ctx, "SET", balance, "50")
//	}
//	results, err := tx.Exec(ctx)
//	if err == nil && results == nil {
//		return errors.New("the balance changed meanwhile, try again")
//	}
//
// It holds the whole client until Exec, Discard or [Client.Unwatch]: calls from
// other goroutines wait or run inside this session. Use a separate client for
// it. All keys must share one hash slot on a cluster. To change a single key,
// [KeyValueStore.CAS] is simpler.
func (c *Client) Watch(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return errors.New("WATCH requires at least one key")
	}
	if err := validatePublicStringKeys(keys); err != nil {
		return err
	}
	if err := c.legacyGate.lock(ctx); err != nil {
		return err
	}
	defer c.legacyGate.unlock()
	args := []any{"WATCH"}
	for _, key := range keys {
		args = append(args, key)
	}
	c.legacyMu.Lock()
	defer c.legacyMu.Unlock()
	if c.legacy != nil {
		return errors.New("a WATCH/MULTI session is already active")
	}
	keyArgs := make([]any, len(keys))
	for index, key := range keys {
		keyArgs[index] = key
	}
	session, err := c.acquireCommandSession(ctx, keyArgs...)
	if err != nil {
		return err
	}
	response, err := session.Do(ctx, args...)
	if err != nil {
		session.Abort(err)
		return err
	}
	if _, err = responseOK(response, nil); err != nil {
		session.Abort(err)
		return err
	}
	c.setLegacySessionLocked(session)
	return nil
}

// Unwatch ends the session that [Client.Watch] began, without a transaction.
// Call it when the check says there is nothing to do.
//
//	if err := client.Watch(ctx, "stock:7"); err != nil {
//		return err
//	}
//	left, err := client.KV().Get(ctx, "stock:7")
//	if err != nil || left == nil {
//		_ = client.Unwatch(ctx) // nothing to sell
//		return err
//	}
func (c *Client) Unwatch(ctx context.Context) error {
	if err := c.legacyGate.lock(ctx); err != nil {
		return err
	}
	defer c.legacyGate.unlock()
	c.legacyMu.Lock()
	if c.legacy == nil {
		c.legacyMu.Unlock()
		return errors.New("UNWATCH requires an active WATCH session")
	}
	if c.legacyMulti {
		c.legacyMu.Unlock()
		return errors.New("UNWATCH cannot be used during MULTI")
	}
	session := c.legacy
	c.setLegacySessionLocked(nil)
	c.legacyMu.Unlock()
	response, err := session.Do(ctx, "UNWATCH")
	if err == nil {
		_, err = responseOK(response, nil)
	}
	finishCommandSession(session, err)
	return err
}

// Multi starts a transaction that the client itself holds: every following
// command of this client is queued and answers "QUEUED", until [Client.Exec]
// runs them. Prefer [Client.Transaction], which keeps the queue in a value of
// its own, so that other goroutines cannot add to it by accident.
//
//	if err := client.Multi(ctx); err != nil {
//		return err
//	}
//	if _, err := client.Command(ctx, "SET", "{order:1001}:status", "paid"); err != nil {
//		return err
//	}
//	if _, err := client.Command(ctx, "DEL", "{order:1001}:basket"); err != nil {
//		return err
//	}
//	replies, err := client.Exec(ctx) // both or none; {} puts the keys in one slot
func (c *Client) Multi(ctx context.Context) error {
	if err := c.legacyGate.lock(ctx); err != nil {
		return err
	}
	defer c.legacyGate.unlock()
	c.legacyMu.Lock()
	defer c.legacyMu.Unlock()
	if c.legacy != nil && c.legacyMulti {
		return errors.New("MULTI is already active")
	}
	if c.legacy == nil {
		session, err := c.acquireCommandSession(ctx)
		if err != nil {
			return err
		}
		c.setLegacySessionLocked(session)
	}
	response, err := c.legacy.Do(ctx, "MULTI")
	if err != nil {
		c.legacy.Abort(err)
		c.setLegacySessionLocked(nil)
		return err
	}
	if _, err = responseOK(response, nil); err != nil {
		c.legacy.Abort(err)
		c.setLegacySessionLocked(nil)
		return err
	}
	c.legacyMulti = true
	return nil
}

// Exec runs what was queued after [Client.Multi] and returns the replies in
// order, or a nil slice when a watched key changed.
//
//	if err := client.Multi(ctx); err != nil {
//		return err
//	}
//	if _, err := client.Command(ctx, "INCR", "visits"); err != nil {
//		return err
//	}
//	replies, err := client.Exec(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println("visits:", replies[0])
func (c *Client) Exec(ctx context.Context) ([]any, error) {
	if err := c.legacyGate.lock(ctx); err != nil {
		return nil, err
	}
	defer c.legacyGate.unlock()
	c.legacyMu.Lock()
	if c.legacy == nil {
		c.legacyMu.Unlock()
		return nil, errors.New("EXEC requires an active MULTI session")
	}
	if !c.legacyMulti {
		c.legacyMu.Unlock()
		return nil, errors.New("EXEC requires MULTI after WATCH")
	}
	session := c.legacy
	c.setLegacySessionLocked(nil)
	c.legacyMu.Unlock()
	value, err := session.Do(ctx, "EXEC")
	if err != nil {
		session.Abort(err)
		return nil, err
	}
	items, parseErr := transactionArray(value, nil)
	finishCommandSession(session, parseErr)
	return items, parseErr
}

// Discard drops what was queued after [Client.Multi], and ends the session.
//
//	if err := client.Multi(ctx); err != nil {
//		return err
//	}
//	if _, err := client.Command(ctx, "SET", "{order:1001}:status", "paid"); err != nil {
//		return errors.Join(err, client.Discard(ctx))
//	}
func (c *Client) Discard(ctx context.Context) error {
	if err := c.legacyGate.lock(ctx); err != nil {
		return err
	}
	defer c.legacyGate.unlock()
	c.legacyMu.Lock()
	if c.legacy == nil {
		c.legacyMu.Unlock()
		return errors.New("DISCARD requires an active MULTI session")
	}
	if !c.legacyMulti {
		c.legacyMu.Unlock()
		return errors.New("DISCARD requires MULTI after WATCH")
	}
	session := c.legacy
	c.setLegacySessionLocked(nil)
	c.legacyMu.Unlock()
	response, err := session.Do(ctx, "DISCARD")
	if err == nil {
		_, err = responseOK(response, nil)
	}
	finishCommandSession(session, err)
	return err
}

func (c *Client) currentLegacySession() commandSession {
	session, _ := c.currentLegacySessionState()
	return session
}

func (c *Client) currentLegacySessionState() (commandSession, bool) {
	if !c.legacyActive.Load() {
		return nil, false
	}
	c.legacyMu.Lock()
	defer c.legacyMu.Unlock()
	return c.legacy, c.legacyMulti
}

func (c *Client) setLegacySessionLocked(session commandSession) {
	c.legacy = session
	c.legacyMulti = false
	c.legacyActive.Store(session != nil)
}

func affineCommandArgs(args []any) []any {
	if len(args) == 0 || commandPart(args[0]) == "COMMAND_EXEC" {
		return append([]any(nil), args...)
	}
	command, _ := commandText(args[0])
	out := make([]any, 0, len(args)+1)
	out = append(out, "COMMAND_EXEC", command)
	return append(out, args[1:]...)
}

func connectionStateCommand(args []any) (string, bool) {
	if len(args) == 0 {
		return "", false
	}
	name := commandPart(args[0])
	if name == "COMMAND_EXEC" && len(args) > 1 {
		name = commandPart(args[1])
	}
	switch name {
	case "WATCH", "UNWATCH", "MULTI", "EXEC", "DISCARD":
		return name, true
	default:
		return name, false
	}
}

func connectionStateMutationCommand(args []any) (string, bool) {
	if len(args) == 0 {
		return "", false
	}
	offset := 0
	name := commandPart(args[0])
	if name == "COMMAND_EXEC" && len(args) > 1 {
		offset = 1
		name = commandPart(args[1])
	}
	if name == "CLIENT" && len(args) > offset+1 && commandPart(args[offset+1]) == "SETNAME" {
		name = "CLIENT.SETNAME"
	}
	switch name {
	case "AUTH", "CLIENT.SETNAME", "HELLO", "QUIT", "RESET", "SANDBOX", "STARTUP", "SUBSCRIBE_EVENTS", "UNSUBSCRIBE_EVENTS", "WINDOW_UPDATE":
		return name, true
	default:
		return name, false
	}
}

func finishCommandSession(session commandSession, err error) {
	if err != nil {
		session.Abort(err)
		return
	}
	session.Release()
}

func transactionArray(value any, err error) ([]any, error) {
	if err != nil || value == nil {
		return nil, err
	}
	items, ok := value.([]any)
	if !ok {
		return nil, errors.New("expected EXEC array response")
	}
	return items, nil
}

// CommandExec sends a command by name through the server's general command
// entry instead of the special operation it may have in the native protocol.
// The reply is the same as that of [Client.Command], which is the one to use
// unless you need [Client.CommandExecWithContext].
//
//	reply, err := client.CommandExec(ctx, "GET", "order:1001")
func (c *Client) CommandExec(ctx context.Context, command string, args ...any) (any, error) {
	return c.CommandExecWithContext(ctx, command, nil, args...)
}

// CommandExecWithContext is [Client.CommandExec] with a [RequestContext], which
// tells a gateway or an audit log for whom the command runs. A nil context is
// the same as CommandExec.
//
//	reply, err := client.CommandExecWithContext(ctx, "GET",
//		&ferricstore.RequestContext{Subject: "user:42", Tenant: "acme"}, "order:1001")
func (c *Client) CommandExecWithContext(ctx context.Context, command string, requestContext *RequestContext, args ...any) (any, error) {
	payload := []any{"COMMAND_EXEC", command}
	payload = append(payload, args...)
	if requestContext != nil {
		payload = appendNativeRequestContext(payload, requestContext)
	}
	return c.Command(ctx, payload...)
}

// Transaction starts a transaction: the commands you give it run together when
// you call Exec. Use it when two keys must change together, such as moving
// money between accounts. It continues the session of a preceding
// [Client.Watch].
//
//	tx, err := client.Transaction(ctx)
//	if err != nil {
//		return err
//	}
//	defer tx.Discard(ctx) // no effect after Exec
//	if _, err := tx.Command(ctx, "DECRBY", "{shop}:stock:book", 1); err != nil {
//		return err
//	}
//	if _, err := tx.Command(ctx, "RPUSH", "{shop}:to-ship", "order:1001"); err != nil {
//		return err
//	}
//	results, err := tx.Exec(ctx)
//
// On a cluster use [Client.TransactionForKeys]. Over HTTP it fails, because a
// transaction belongs to one connection.
func (c *Client) Transaction(ctx context.Context) (*Transaction, error) {
	return c.transactionForKeys(ctx, nil)
}

// TransactionForKeys starts a transaction on the node that owns keys. A cluster
// client needs it to know where to go. All keys must share one hash slot, which
// a common tag in braces ensures.
//
//	tx, err := client.TransactionForKeys(ctx, "{order:1001}:status", "{order:1001}:log")
//	if err != nil {
//		return err
//	}
//	defer tx.Discard(ctx)
//	_, _ = tx.Command(ctx, "SET", "{order:1001}:status", "shipped")
//	_, _ = tx.Command(ctx, "RPUSH", "{order:1001}:log", "shipped")
//	_, err = tx.Exec(ctx)
func (c *Client) TransactionForKeys(ctx context.Context, keys ...string) (*Transaction, error) {
	if len(keys) == 0 {
		return nil, errors.New("TransactionForKeys requires at least one key")
	}
	if err := validatePublicStringKeys(keys); err != nil {
		return nil, err
	}
	keyArgs := make([]any, len(keys))
	for index, key := range keys {
		keyArgs[index] = key
	}
	return c.transactionForKeys(ctx, keyArgs)
}

func (c *Client) transactionForKeys(ctx context.Context, keys []any) (*Transaction, error) {
	if err := c.legacyGate.lock(ctx); err != nil {
		return nil, err
	}
	defer c.legacyGate.unlock()
	c.legacyMu.Lock()
	if c.legacy != nil && c.legacyMulti {
		c.legacyMu.Unlock()
		return nil, errors.New("cannot start an explicit transaction while legacy MULTI is active")
	}
	if c.legacy != nil && len(keys) > 0 {
		c.legacyMu.Unlock()
		return nil, errors.New("TransactionForKeys cannot replace an active WATCH session; use Transaction")
	}
	session := c.legacy
	c.setLegacySessionLocked(nil)
	c.legacyMu.Unlock()
	if session == nil {
		var err error
		session, err = c.acquireCommandSession(ctx, keys...)
		if err != nil {
			return nil, err
		}
	}
	response, err := session.Do(ctx, "MULTI")
	if err != nil {
		session.Abort(err)
		return nil, err
	}
	if _, err = responseOK(response, nil); err != nil {
		session.Abort(err)
		return nil, err
	}
	t := &Transaction{session: session, done: make(chan struct{})}
	if ctx != nil && ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
				t.abort(ctx.Err())
			case <-t.done:
			}
		}()
	}
	return t, nil
}

func (c *Client) acquireCommandSession(ctx context.Context, keys ...any) (commandSession, error) {
	if provider, ok := c.exec.(commandSessionProvider); ok {
		session, err := provider.acquireCommandSession(ctx, keys...)
		if err != nil {
			return nil, err
		}
		if interfaceIsNil(session) {
			return nil, errors.New("transaction executor returned a nil connection-affine session")
		}
		return session, nil
	}
	return nil, errors.New("transactions require an executor with connection-affine session support")
}

type clientCommandSession struct {
	commandSession
	release func()
	once    sync.Once
}

func (s *clientCommandSession) Abort(err error) {
	s.commandSession.Abort(err)
	s.finish()
}

func (s *clientCommandSession) Release() {
	s.commandSession.Release()
	s.finish()
}

func (s *clientCommandSession) finish() {
	s.once.Do(func() {
		if s.release != nil {
			s.release()
		}
	})
}

// Command adds one command to the transaction. It returns "QUEUED", not the
// result, which [Transaction.Exec] delivers. An error means the server refused
// the command; discard the transaction then.
//
//	tx, err := client.Transaction(ctx)
//	if err != nil {
//		return err
//	}
//	defer tx.Discard(ctx)
//	if _, err := tx.Command(ctx, "INCR", "orders:total"); err != nil {
//		return err
//	}
//	_, err = tx.Exec(ctx)
func (t *Transaction) Command(ctx context.Context, args ...any) (any, error) {
	if err := validateCommandArgs(args); err != nil {
		return nil, err
	}
	if name, stateful := connectionStateCommand(args); stateful {
		return nil, fmt.Errorf("%s cannot be queued inside a transaction", name)
	}
	if name, mutates := connectionStateMutationCommand(args); mutates {
		return nil, fmt.Errorf("%s is connection-local and cannot be queued inside a transaction", name)
	}
	if err := validateV080TransactionCommand(args); err != nil {
		return nil, err
	}
	if err := t.opMu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer t.opMu.Unlock()
	if err := t.closedStateError(); err != nil {
		return nil, err
	}
	payload := affineCommandArgs(args)
	value, err := t.session.Do(ctx, payload...)
	if err != nil {
		var routeErr *topologyTransactionRouteError
		if errors.As(err, &routeErr) {
			return nil, err
		}
		t.abort(err)
		return nil, err
	}
	status, statusErr := responseString(value, nil)
	if statusErr != nil || !strings.EqualFold(status, "QUEUED") {
		err := fmt.Errorf("transaction command returned %T (%v), expected QUEUED string", value, value)
		t.abort(err)
		return nil, err
	}
	if err := t.closedStateError(); err != nil {
		return nil, err
	}
	return value, nil
}

// Exec runs the queued commands as one step and returns their replies in order.
// A nil slice without an error means a watched key changed and nothing ran. A
// command that fails while running does not undo the others.
//
//	tx, err := client.Transaction(ctx)
//	if err != nil {
//		return err
//	}
//	defer tx.Discard(ctx)
//	_, _ = tx.Command(ctx, "SET", "{shop}:open", "1")
//	_, _ = tx.Command(ctx, "INCR", "{shop}:openings")
//	results, err := tx.Exec(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(results[1]) // the number of openings
func (t *Transaction) Exec(ctx context.Context) ([]any, error) {
	if err := t.opMu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer t.opMu.Unlock()
	if err := t.closedStateError(); err != nil {
		return nil, err
	}
	value, err := t.session.Do(ctx, "EXEC")
	if err != nil {
		t.abort(err)
		return nil, err
	}
	items, err := transactionArray(value, nil)
	if err != nil {
		t.abort(err)
		return nil, err
	}
	t.release()
	return items, nil
}

// Discard drops the queued commands and frees the session. After Exec it does
// nothing, so it is safe to defer.
//
//	tx, err := client.Transaction(ctx)
//	if err != nil {
//		return err
//	}
//	defer tx.Discard(ctx)
func (t *Transaction) Discard(ctx context.Context) error {
	if err := t.opMu.LockContext(ctx); err != nil {
		return err
	}
	defer t.opMu.Unlock()
	if err := t.closedStateError(); err != nil {
		return err
	}
	response, err := t.session.Do(ctx, "DISCARD")
	if err != nil {
		t.abort(err)
		return err
	}
	if _, err = responseOK(response, nil); err != nil {
		t.abort(err)
		return err
	}
	t.release()
	return nil
}

func (t *Transaction) abort(err error) {
	if !t.markClosed(err) {
		return
	}
	t.session.Abort(err)
	t.finish()
}

func (t *Transaction) release() {
	if !t.markClosed(nil) {
		return
	}
	t.session.Release()
	t.finish()
}

func (t *Transaction) markClosed(err error) bool {
	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	if t.closed {
		return false
	}
	t.closed = true
	t.closeErr = err
	return true
}

func (t *Transaction) closedStateError() error {
	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	if !t.closed {
		return nil
	}
	if t.closeErr != nil {
		return t.closeErr
	}
	return errors.New("transaction is closed")
}

func (t *Transaction) finish() {
	t.once.Do(func() { close(t.done) })
}
