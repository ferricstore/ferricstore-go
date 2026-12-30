package ferricstore

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// PubSub receives messages that other clients publish to channels, and events
// of the server. Pub/sub is a live broadcast: whoever is not connected misses
// the message, and nothing is stored. Use a [StreamStore] for messages that
// must not be lost, and a [Queue] for work.
//
//	subscription, err := client.OpenPubSub()
//	if err != nil {
//		return err
//	}
//	if _, err := subscription.Subscribe(ctx, "orders"); err != nil {
//		return err
//	}
//	for {
//		message, err := subscription.Next(ctx)
//		if err != nil {
//			return err
//		}
//		if message.Kind == "message" {
//			fmt.Printf("%s: %s\n", message.Channel, message.Payload)
//		}
//	}
//
// After a lost connection it connects again and repeats its subscriptions.
// Legacy command, kept for compatibility: ferricstore2 does not support it. It
// works on native connections, not over HTTP.
type PubSub struct {
	// exec retains the originally selected executor for compatibility with
	// package-internal diagnostics. Runtime operations use currentExec so a
	// topology-backed view can atomically move away from a retired adapter.
	exec           *NativeExecutor
	currentExec    *atomic.Pointer[NativeExecutor]
	selectExecutor pubSubExecutorSelector
	owned          bool
	*pubSubState
}

type pubSubExecutorSelector interface {
	pubSubControlAdapter(context.Context, *NativeExecutor) (*NativeExecutor, error)
}

type pubSubState struct {
	mu             sync.Mutex
	replayMu       sync.Mutex
	channels       map[string]struct{}
	patterns       map[string]struct{}
	shardChannels  map[string]struct{}
	eventReplays   []pubSubEventReplay
	lastExecutor   *NativeExecutor
	lastGeneration uint64

	eventMu            sync.Mutex
	eventReading       bool
	eventChanged       chan struct{}
	messageEvents      []nativeQueuedEvent
	nativeEvents       []nativeQueuedEvent
	eventBufferedBytes int
}

func newPubSub(exec *NativeExecutor, owned bool) *PubSub {
	pubsub := &PubSub{
		exec:        exec,
		currentExec: new(atomic.Pointer[NativeExecutor]),
		owned:       owned,
		pubSubState: &pubSubState{},
	}
	pubsub.currentExec.Store(exec)
	return pubsub
}

func (p *PubSub) nativeExecutor() *NativeExecutor {
	if p == nil {
		return nil
	}
	if p.currentExec != nil {
		if exec := p.currentExec.Load(); exec != nil {
			return exec
		}
	}
	return p.exec
}

type pubSubEventReplay struct {
	opcode  uint16
	payload map[string]any
}

// PubSubMessage is a published message, or the confirmation of a subscription.
type PubSubMessage struct {
	// Kind is "message" for a channel, "pmessage" for a pattern and "smessage"
	// for a shard channel. A confirmation has "subscribe", "unsubscribe" and so
	// on.
	Kind string
	// Channel is where the message was published.
	Channel string
	// Pattern is the pattern that matched, for the kind "pmessage".
	Pattern string
	// Payload is the published text as []byte; the codec of the client is not
	// applied. It is nil in a confirmation.
	Payload any
	// Count is the number of subscriptions this connection has, in a
	// confirmation; 0 in a message.
	Count int64
	// Raw is the message as the server sent it, for fields this type does not
	// have.
	Raw any
}

// NativeEvent is news the server sends without being asked, for example that a
// Flow became due.
type NativeEvent struct {
	// Opcode is the number of the event in the native protocol.
	Opcode uint16
	// LaneID is the request queue the event came on; 0 is the control lane.
	LaneID uint32
	// Flags are the protocol flags of the frame.
	Flags byte
	// Name says what happened: "FLOW_WAKE", "GOAWAY", "TOPOLOGY_CHANGED",
	// "BACKPRESSURE_CHANGED" or "AUTH_INVALIDATED".
	Name string
	// Payload holds the fields of the event; which ones depends on Name.
	Payload map[string]any
	// AtMS is when the server sent the event, in milliseconds since 1970; 0
	// when it did not say.
	AtMS int64
	// Raw is the whole event as the server sent it.
	Raw map[string]any
}

// EventSubscription tells which server events this connection receives now.
type EventSubscription struct {
	// Subscribed lists the events that will arrive.
	Subscribed []string
	// Supported lists all events this server can send.
	Supported []string
	// Raw is the reply as the server sent it.
	Raw map[string]any
}

// FlowWakeSubscriptionOptions says for which Flows the server should send a
// wake event. Type is required; the rest narrows it down.
//
//	subscription, err := client.OpenPubSub()
//	if err != nil {
//		return err
//	}
//	_, err = subscription.SubscribeFlowWake(ctx, ferricstore.FlowWakeSubscriptionOptions{
//		Type:         "email",
//		State:        "queued",
//		PartitionKey: "tenant:acme",
//	})
type FlowWakeSubscriptionOptions struct {
	// Type is the Flow type to watch. It is required.
	Type string
	// State limits the events to one state; leave it empty for all. It excludes
	// States.
	State string
	// States limits the events to several states. It excludes State.
	States []string
	// PartitionKey limits the events to one partition. It excludes
	// PartitionKeys.
	PartitionKey string
	// PartitionKeys limits the events to several partitions. It excludes
	// PartitionKey.
	PartitionKeys []string
	// Priority limits the events to one priority, 0 to 2. Nil means 0, not
	// every priority.
	Priority *int64
	// Limit is how many due Flows one event may announce; nil leaves it to the
	// server.
	Limit *int
}

// NewPubSub opens a connection of its own for pub/sub, so that a flood of
// messages cannot slow down commands. Close it when you are done. For few
// messages [Client.OpenPubSub] saves a connection.
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	if _, err := subscription.Subscribe(ctx, "prices"); err != nil {
//		return err
//	}
//	message, err := subscription.Next(ctx)
func NewPubSub(addr string, opts ...NativeOption) *PubSub {
	exec := NewNativeExecutor(addr, opts...)
	exec.enablePubSubBatchDelivery()
	return newPubSub(exec, true)
}

// NewPubSubFromURL is [NewPubSub] for a ferric:// or ferrics:// URL, with the
// rules of [NewClientFromURL].
//
//	subscription, err := ferricstore.NewPubSubFromURL(os.Getenv("FERRICSTORE_URL"))
//	if err != nil {
//		return err
//	}
//	defer subscription.Close()
func NewPubSubFromURL(rawurl string, opts ...NativeOption) (*PubSub, error) {
	exec, err := NewNativeExecutorFromURL(rawurl, opts...)
	if err != nil {
		return nil, err
	}
	exec.enablePubSubBatchDelivery()
	return newPubSub(exec, true), nil
}

// OpenPubSub receives messages over the connection the client already has. It
// fails for a client over HTTP or with an executor of your own. All views
// opened on one client share one buffer, so a message goes to only one of them:
// open one, or use [NewPubSub] for each reader.
//
//	subscription, err := client.OpenPubSub()
//	if err != nil {
//		return err
//	}
//	if _, err := subscription.Subscribe(ctx, "orders"); err != nil {
//		return err
//	}
//	defer subscription.Unsubscribe(ctx) // Close leaves the shared connection open
func (c *Client) OpenPubSub() (*PubSub, error) {
	if c == nil {
		return nil, errors.New("pubsub requires a native client executor")
	}
	exec := eventExecutor(c.exec)
	native, ok := exec.(*NativeExecutor)
	if ok {
		native.enablePubSubBatchDelivery()
		return newPubSub(native, false), nil
	}
	topology, ok := exec.(*TopologyNativeExecutor)
	if ok {
		control, err := topology.controlAdapter(context.Background())
		if err != nil {
			return nil, err
		}
		control.enablePubSubBatchDelivery()
		pubsub := newPubSub(control, false)
		pubsub.selectExecutor = topology
		return pubsub, nil
	}
	return nil, errors.New("pubsub requires a native client executor")
}

func eventExecutor(exec Executor) Executor {
	// Built-in batching wrappers retain the owning client rather than hiding a
	// separate transport. Unwrap only these known layers; arbitrary executors
	// remain opaque. The depth bound also keeps malformed internal wrapper
	// cycles from looping forever.
	for range 16 {
		switch wrapped := exec.(type) {
		case *AutoBatchExecutor:
			if wrapped == nil || wrapped.client == nil {
				return nil
			}
			exec = wrapped.client.exec
		case *BufferedExecutor:
			if wrapped == nil || wrapped.client == nil {
				return nil
			}
			exec = wrapped.client.exec
		default:
			return exec
		}
	}
	return nil
}

// DroppedEvents counts the server events thrown away on the connections open
// now, because nobody read them in time.
func (e *TopologyNativeExecutor) DroppedEvents() uint64 {
	if e == nil {
		return 0
	}
	e.mu.Lock()
	adapters := make(map[*NativeExecutor]struct{}, len(e.adapters)+len(e.retiringAdapters))
	for _, adapter := range e.adapters {
		if adapter != nil {
			adapters[adapter] = struct{}{}
		}
	}
	for adapter := range e.retiringAdapters {
		if adapter != nil {
			adapters[adapter] = struct{}{}
		}
	}
	e.mu.Unlock()
	var dropped uint64
	for adapter := range adapters {
		dropped += adapter.DroppedEvents()
	}
	return dropped
}

// Close ends a connection opened by [NewPubSub]. On a view from
// [Client.OpenPubSub] it does nothing, because the client still uses the
// connection; unsubscribe there instead.
func (p *PubSub) Close() error {
	exec := p.nativeExecutor()
	if exec == nil {
		return nil
	}
	if !p.owned {
		return nil
	}
	return exec.Close()
}

// DroppedEvents counts the messages and events lost because Next was not called
// often enough and the buffer of 4,096 was full. Read it now and then in a
// consumer that must notice gaps.
func (p *PubSub) DroppedEvents() uint64 {
	exec := p.nativeExecutor()
	if exec == nil {
		return 0
	}
	return exec.DroppedEvents()
}

// Subscribe starts to receive messages from channels with exactly these names,
// and returns the confirmation. At least one name is required.
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	if _, err := subscription.Subscribe(ctx, "orders", "returns"); err != nil {
//		return err
//	}
//	if _, err := client.Publish(ctx, "orders", "order:1001 paid"); err != nil {
//		return err
//	}
//	message, err := subscription.Next(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s %s\n", message.Channel, message.Payload) // orders order:1001 paid
func (p *PubSub) Subscribe(ctx context.Context, channels ...string) (PubSubMessage, error) {
	if len(channels) == 0 {
		return PubSubMessage{}, errors.New("SUBSCRIBE requires at least one channel")
	}
	args := []any{"SUBSCRIBE"}
	for _, channel := range channels {
		args = append(args, channel)
	}
	return p.pubsubCommand(ctx, args...)
}

// Unsubscribe stops the given channels, or all channels when none is given.
// Patterns stay.
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	_, _ = subscription.Subscribe(ctx, "orders", "returns")
//	_, err := subscription.Unsubscribe(ctx, "returns")
func (p *PubSub) Unsubscribe(ctx context.Context, channels ...string) (PubSubMessage, error) {
	args := []any{"UNSUBSCRIBE"}
	for _, channel := range channels {
		args = append(args, channel)
	}
	return p.pubsubCommand(ctx, args...)
}

// PSubscribe receives messages from every channel whose name matches a pattern:
// * stands for any text, ? for one character, [ab] for one of these. The
// channel need not exist yet. Messages have the kind "pmessage".
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	if _, err := subscription.PSubscribe(ctx, "tenant:*:orders"); err != nil {
//		return err
//	}
//	_, _ = client.Publish(ctx, "tenant:acme:orders", "order:1001")
//	message, err := subscription.Next(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(message.Pattern, message.Channel) // tenant:*:orders tenant:acme:orders
func (p *PubSub) PSubscribe(ctx context.Context, patterns ...string) (PubSubMessage, error) {
	if len(patterns) == 0 {
		return PubSubMessage{}, errors.New("PSUBSCRIBE requires at least one pattern")
	}
	args := []any{"PSUBSCRIBE"}
	for _, pattern := range patterns {
		args = append(args, pattern)
	}
	return p.pubsubCommand(ctx, args...)
}

// PUnsubscribe stops the given patterns, or all patterns when none is given.
// Channels stay.
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	_, _ = subscription.PSubscribe(ctx, "tenant:*")
//	_, err := subscription.PUnsubscribe(ctx, "tenant:*")
func (p *PubSub) PUnsubscribe(ctx context.Context, patterns ...string) (PubSubMessage, error) {
	args := []any{"PUNSUBSCRIBE"}
	for _, pattern := range patterns {
		args = append(args, pattern)
	}
	return p.pubsubCommand(ctx, args...)
}

// SSubscribe subscribes to shard channels. They are separate from normal
// channels: only [Client.SPublish] reaches them, and messages have the kind
// "smessage".
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	if _, err := subscription.SSubscribe(ctx, "{tenant:acme}:orders"); err != nil {
//		return err
//	}
//	_, _ = client.SPublish(ctx, "{tenant:acme}:orders", "order:1001")
//	message, err := subscription.Next(ctx)
func (p *PubSub) SSubscribe(ctx context.Context, channels ...string) (PubSubMessage, error) {
	if len(channels) == 0 {
		return PubSubMessage{}, errors.New("SSUBSCRIBE requires at least one channel")
	}
	args := []any{"SSUBSCRIBE"}
	for _, channel := range channels {
		args = append(args, channel)
	}
	return p.pubsubCommand(ctx, args...)
}

// SUnsubscribe stops the given shard channels, or all of them when none is
// given.
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	_, _ = subscription.SSubscribe(ctx, "{tenant:acme}:orders")
//	_, err := subscription.SUnsubscribe(ctx)
func (p *PubSub) SUnsubscribe(ctx context.Context, channels ...string) (PubSubMessage, error) {
	args := []any{"SUNSUBSCRIBE"}
	for _, channel := range channels {
		args = append(args, channel)
	}
	return p.pubsubCommand(ctx, args...)
}

// SubscribeEvents asks for events of the server itself by name, such as
// "TOPOLOGY_CHANGED"; [EventSubscription] lists what it supports. Read them
// with [PubSub.NextEvent]. For due Flows use [PubSub.SubscribeFlowWake], which
// has filters.
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	events, err := subscription.SubscribeEvents(ctx, "TOPOLOGY_CHANGED")
//	if err != nil {
//		return err
//	}
//	fmt.Println(events.Supported)
func (p *PubSub) SubscribeEvents(ctx context.Context, events ...string) (EventSubscription, error) {
	return p.eventSubscription(ctx, nativeOpSubscribeEvents, map[string]any{"events": eventArgs(events)})
}

// UnsubscribeEvents stops events by name.
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	_, _ = subscription.SubscribeEvents(ctx, "TOPOLOGY_CHANGED")
//	_, err := subscription.UnsubscribeEvents(ctx, "TOPOLOGY_CHANGED")
func (p *PubSub) UnsubscribeEvents(ctx context.Context, events ...string) (EventSubscription, error) {
	return p.eventSubscription(ctx, nativeOpUnsubscribeEvents, map[string]any{"events": eventArgs(events)})
}

// SubscribeFlowWake asks for an event when a Flow of this type becomes due, so
// that a claim loop of your own need not poll. The event is a hint without a
// promise: it can be lost, and another worker can be faster, so still claim
// after a pause. A [QueueWorker] does all this by itself.
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	_, err := subscription.SubscribeFlowWake(ctx, ferricstore.FlowWakeSubscriptionOptions{
//		Type: "email", State: "queued",
//	})
//	if err != nil {
//		return err
//	}
//	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
//	defer cancel()
//	_, _ = subscription.NextEvent(wait) // woken, or five seconds passed: claim now
//
// Kept for compatibility: ferricstore2 does not support it. Use
// [Client.OpenPushSubscription], which delivers the claimed Flows themselves.
func (p *PubSub) SubscribeFlowWake(ctx context.Context, opt FlowWakeSubscriptionOptions) (EventSubscription, error) {
	if err := validateFlowWakeSubscriptionOptions(opt); err != nil {
		return EventSubscription{}, err
	}
	flowWake := map[string]any{"type": opt.Type}
	appendOptMap(flowWake, "state", opt.State)
	if len(opt.States) > 0 {
		states := make([]any, 0, len(opt.States))
		for _, state := range opt.States {
			states = append(states, state)
		}
		flowWake["states"] = states
	}
	appendOptMap(flowWake, "partition_key", opt.PartitionKey)
	if len(opt.PartitionKeys) > 0 {
		partitions := make([]any, 0, len(opt.PartitionKeys))
		for _, partition := range opt.PartitionKeys {
			partitions = append(partitions, partition)
		}
		flowWake["partition_keys"] = partitions
	}
	if opt.Priority != nil {
		flowWake["priority"] = *opt.Priority
	} else {
		flowWake["priority"] = int64(0)
	}
	if opt.Limit != nil {
		flowWake["limit"] = int64(*opt.Limit)
	}
	return p.eventSubscription(ctx, nativeOpSubscribeEvents, map[string]any{
		"events":    []any{"FLOW_WAKE"},
		"flow_wake": flowWake,
	})
}

// Next waits for the next published message, until ctx ends. Call it in a loop;
// confirmations of a subscription on a shared connection are not returned here.
// After an error of the connection call it again: it connects and subscribes
// again.
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	_, _ = subscription.Subscribe(ctx, "orders")
//	wait, cancel := context.WithTimeout(ctx, time.Minute)
//	defer cancel()
//	message, err := subscription.Next(wait)
//	if errors.Is(err, context.DeadlineExceeded) {
//		fmt.Println("no order for a minute")
//	}
func (p *PubSub) Next(ctx context.Context) (PubSubMessage, error) {
	if p.nativeExecutor() == nil {
		return PubSubMessage{}, errors.New("pubsub is closed")
	}
	value, err := p.nextDemultiplexedEvent(ctx, pubSubRedisEvent)
	if err != nil {
		return PubSubMessage{}, err
	}
	return parsePubSubMessage(nativeServerEventValue(value))
}

// NextEvent waits for the next server event asked for with
// [PubSub.SubscribeEvents] or [PubSub.SubscribeFlowWake], until ctx ends.
// Published messages do not appear here.
//
//	subscription := ferricstore.NewPubSub("127.0.0.1:6388")
//	defer subscription.Close()
//	_, _ = subscription.SubscribeEvents(ctx, "TOPOLOGY_CHANGED")
//	wait, cancel := context.WithTimeout(ctx, time.Minute)
//	defer cancel()
//	event, err := subscription.NextEvent(wait)
//	if err == nil {
//		fmt.Println(event.Name, event.Payload)
//	}
func (p *PubSub) NextEvent(ctx context.Context) (NativeEvent, error) {
	if p.nativeExecutor() == nil {
		return NativeEvent{}, errors.New("pubsub is closed")
	}
	value, err := p.nextDemultiplexedEvent(ctx, pubSubNativeEvent)
	if err != nil {
		return NativeEvent{}, err
	}
	return nativeEventFromServerValue(value)
}

func (p *PubSub) pubsubCommand(ctx context.Context, args ...any) (PubSubMessage, error) {
	if p.nativeExecutor() == nil {
		return PubSubMessage{}, errors.New("pubsub is closed")
	}
	p.replayMu.Lock()
	defer p.replayMu.Unlock()
	value, stamp, err := p.requestWithReplayRetryLocked(ctx, func(exec *NativeExecutor) (any, error) {
		return exec.command(ctx, args...)
	})
	if err != nil {
		return PubSubMessage{}, err
	}
	message, err := pubSubAcknowledgementFromNative(value, asString(args[0]), args[1:]...)
	if err != nil {
		return PubSubMessage{}, err
	}
	p.trackPubSubCommand(args)
	reconnected := !p.connectionStampCurrent(stamp)
	if reconnected {
		p.requireReplayFromStamp(stamp)
		if err := p.reconnectAndReplayLocked(ctx); err != nil {
			return PubSubMessage{}, err
		}
	}
	if reconnected {
		message.Count = p.trackedPubSubCount(asString(args[0]))
	}
	return message, nil
}

func (p *PubSub) eventSubscription(ctx context.Context, opcode uint16, payload map[string]any) (EventSubscription, error) {
	if p.nativeExecutor() == nil {
		return EventSubscription{}, errors.New("pubsub is closed")
	}
	p.replayMu.Lock()
	defer p.replayMu.Unlock()
	value, stamp, err := p.requestWithReplayRetryLocked(ctx, func(exec *NativeExecutor) (any, error) {
		return exec.request(ctx, opcode, 0, payload, 0)
	})
	if err != nil {
		return EventSubscription{}, err
	}
	m, err := nativeMap(value)
	if err != nil {
		return EventSubscription{}, err
	}
	subscribed, err := pubSubStringList(m["subscribed"], "subscribed")
	if err != nil {
		return EventSubscription{}, err
	}
	supported, err := pubSubStringList(m["supported"], "supported")
	if err != nil {
		return EventSubscription{}, err
	}
	p.trackEventSubscription(opcode, payload)
	if !p.connectionStampCurrent(stamp) {
		p.requireReplayFromStamp(stamp)
		if err := p.reconnectAndReplayLocked(ctx); err != nil {
			return EventSubscription{}, err
		}
	}
	return EventSubscription{
		Subscribed: subscribed,
		Supported:  supported,
		Raw:        m,
	}, nil
}
