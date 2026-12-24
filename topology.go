package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
)

const routeSlotCount = 1024
const routeSlotMask = routeSlotCount - 1
const maxTopologyConcurrentTasks = 32

// EndpointPolicy says which addresses a cluster client may connect to when a
// server tells it where a partition lives. It protects credentials from being
// sent to an address that the client was not told to trust.
type EndpointPolicy string

const (
	// EndpointPolicySeedHosts allows only the hosts of the URLs you gave, and
	// those of [WithTopologyTrustedHosts]. It is the default.
	EndpointPolicySeedHosts EndpointPolicy = "seed_hosts"
	// EndpointPolicyAny allows every address a server announces. Use it only
	// inside a network you trust.
	EndpointPolicyAny EndpointPolicy = "any"
	// EndpointPolicyNone allows no announced address: the client stays on the
	// URLs you gave.
	EndpointPolicyNone EndpointPolicy = "none"
)

// RoutingEndpoint is the address of one node, as the cluster announces it.
type RoutingEndpoint struct {
	// Node is the name of the node inside the cluster.
	Node string
	// Host is the host name or IP address for clients.
	Host string
	// NativePort is the port for ferric:// connections; 0 when there is none.
	NativePort int
	// NativeTLSPort is the port for ferrics:// connections; 0 when there is
	// none.
	NativeTLSPort int
}

// RoutingRoute says where one key lives: on which shard, and which node leads
// that shard.
type RoutingRoute struct {
	// Shard is the number of the shard that stores the key.
	Shard int
	// LaneID is the request queue of the connection that serves this shard.
	LaneID uint32
	// EndpointKey identifies the endpoint in the map that
	// [RoutingTopology.Endpoints] returns.
	EndpointKey string
	// Endpoint is the address of the node that leads the shard.
	Endpoint RoutingEndpoint
	// LeaderNode is the cluster name of that node.
	LeaderNode string
	// Slot is the hash slot of the key, 0 to 1023. Keys in one slot always live
	// together.
	Slot int
}

// RoutingTopology is the map from hash slots to nodes at one moment.
// [TopologyNativeExecutor] keeps one and does not hand it out; ask
// [TopologyNativeExecutor.Route] where a key lives.
type RoutingTopology struct {
	// RouteEpoch grows each time the cluster moves a shard, so a higher number
	// is a newer map.
	RouteEpoch int64
	// ShardCount is how many shards the cluster has.
	ShardCount int

	slots     [routeSlotCount]*RoutingRoute
	endpoints map[string]RoutingEndpoint
}

// RouteKey finds the shard and node of key, a string, bytes or number. A key
// without a known node is an error.
//
//	func leaderOf(topology *ferricstore.RoutingTopology, orderID string) (string, error) {
//		route, err := topology.RouteKey("order:" + orderID)
//		return route.LeaderNode, err
//	}
func (t *RoutingTopology) RouteKey(key any) (RoutingRoute, error) {
	if t == nil {
		return RoutingRoute{}, errors.New("ferricstore topology is empty")
	}
	if !isRouteKey(key) {
		return RoutingRoute{}, fmt.Errorf("unsupported routing key type %T", key)
	}
	if reservedInternalKey(key) {
		return RoutingRoute{}, errReservedInternalKey
	}
	return t.routeSlot(routeSlotForKey(key))
}

func (t *RoutingTopology) routeSlot(slot int) (RoutingRoute, error) {
	if slot < 0 || slot >= routeSlotCount {
		return RoutingRoute{}, fmt.Errorf("invalid routing slot %d", slot)
	}
	route := t.slots[slot]
	if route == nil {
		return RoutingRoute{}, fmt.Errorf("no route for slot %d", slot)
	}
	out := *route
	out.Slot = slot
	return out, nil
}

// Endpoints returns the nodes that lead at least one shard, by endpoint key.
// The map is a copy.
func (t *RoutingTopology) Endpoints() map[string]RoutingEndpoint {
	if t == nil || len(t.endpoints) == 0 {
		return map[string]RoutingEndpoint{}
	}
	out := make(map[string]RoutingEndpoint, len(t.endpoints))
	for key, endpoint := range t.endpoints {
		out[key] = endpoint
	}
	return out
}

func emptyRoutingTopology() *RoutingTopology {
	return &RoutingTopology{endpoints: make(map[string]RoutingEndpoint)}
}

// TopologyOption changes how a cluster client is built, for example which
// addresses it may use. A nil option is skipped.
type TopologyOption func(*topologyNativeOptions)

type topologyNativeOptions struct {
	endpointPolicy    EndpointPolicy
	endpointValidator func(RoutingEndpoint) bool
	nativeOptions     []NativeOption
	clientOptions     []ClientOption
	trustedHosts      []string
	warmConnections   bool
	crossShardWrites  CrossShardWritePolicy
}

// CrossShardWritePolicy says what happens to one DEL or UNLINK whose keys live
// on several shards. Rejecting it is the safe default, because a failure in the
// middle would leave only some shards changed.
type CrossShardWritePolicy uint8

const (
	// CrossShardWriteReject refuses such a command before anything is sent. It
	// is the default.
	CrossShardWriteReject CrossShardWritePolicy = iota
	// CrossShardWritePerShard runs the command on each shard on its own, and
	// reports a mixed result as a [TopologyPartialWriteError].
	CrossShardWritePerShard
)

// WithTopologyCrossShardWritePolicy allows one [Client.Delete] or
// [Client.Unlink] to remove keys on several shards. Without it such a call is
// an error. Commands that promise to be atomic, such as [KeyValueStore.MSet],
// need all keys in one slot under every policy.
//
//	client, err := ferricstore.NewTopologyClientFromURLs(
//		[]string{"ferric://node-1:6388", "ferric://node-2:6388"},
//		ferricstore.WithTopologyCrossShardWritePolicy(ferricstore.CrossShardWritePerShard))
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	removed, err := client.Delete(ctx, "cart:17", "cart:18", "cart:19")
func WithTopologyCrossShardWritePolicy(policy CrossShardWritePolicy) TopologyOption {
	return func(opts *topologyNativeOptions) {
		opts.crossShardWrites = policy
	}
}

// WithTopologyEndpointPolicy sets which announced addresses the client may
// connect to; see [EndpointPolicy]. The default trusts only the hosts in the
// URLs you gave.
//
//	client, err := ferricstore.NewTopologyClientFromURLs(
//		[]string{"ferric://flows.internal:6388"}, // one name in front of all nodes
//		ferricstore.WithTopologyEndpointPolicy(ferricstore.EndpointPolicyAny))
func WithTopologyEndpointPolicy(policy EndpointPolicy) TopologyOption {
	return func(opts *topologyNativeOptions) {
		opts.endpointPolicy = policy
	}
}

// WithTopologyEndpointValidator lets your own function accept or refuse each
// announced address, for a rule such as "any host of our domain". Returning
// false makes keys of that node fail instead of connecting to it.
//
//	client, err := ferricstore.NewTopologyClientFromURLs(
//		[]string{"ferrics://node-1.flows.internal:6389"},
//		ferricstore.WithTopologyEndpointPolicy(ferricstore.EndpointPolicyAny),
//		ferricstore.WithTopologyEndpointValidator(func(endpoint ferricstore.RoutingEndpoint) bool {
//			return strings.HasSuffix(endpoint.Host, ".flows.internal")
//		}))
func WithTopologyEndpointValidator(validator func(RoutingEndpoint) bool) TopologyOption {
	return func(opts *topologyNativeOptions) {
		opts.endpointValidator = validator
	}
}

// WithTopologyNativeOptions sets credentials, TLS, timeouts and the like for
// the connection to every node.
//
//	client, err := ferricstore.NewTopologyClientFromURLs(
//		[]string{"ferrics://node-1:6389", "ferrics://node-2:6389"},
//		ferricstore.WithTopologyNativeOptions(
//			ferricstore.WithNativeCredentials("billing", os.Getenv("FERRICSTORE_PASSWORD")),
//			ferricstore.WithNativeTLS(tlsConfig),
//		))
func WithTopologyNativeOptions(opts ...NativeOption) TopologyOption {
	return func(options *topologyNativeOptions) {
		options.nativeOptions = append(options.nativeOptions, opts...)
	}
}

// WithTopologyClientOptions sets options of the [Client] itself, such as its
// codec, when [NewTopologyClientFromURLs] builds it. It does nothing for
// [NewTopologyNativeExecutor].
//
//	client, err := ferricstore.NewTopologyClientFromURLs(
//		[]string{"ferric://node-1:6388", "ferric://node-2:6388"},
//		ferricstore.WithTopologyClientOptions(ferricstore.WithCodec(ferricstore.JSONCodec{})))
func WithTopologyClientOptions(opts ...ClientOption) TopologyOption {
	return func(options *topologyNativeOptions) {
		options.clientOptions = append(options.clientOptions, opts...)
	}
}

// WithTopologyTrustedHosts adds hosts the client may connect to, next to those
// in the URLs. Use it when you give one address and the cluster announces its
// nodes under other names.
//
//	client, err := ferricstore.NewTopologyClientFromURLs(
//		[]string{"ferric://flows.internal:6388"},
//		ferricstore.WithTopologyTrustedHosts("node-1.internal", "node-2.internal", "node-3.internal"))
func WithTopologyTrustedHosts(hosts ...string) TopologyOption {
	return func(opts *topologyNativeOptions) {
		opts.trustedHosts = append(opts.trustedHosts, hosts...)
	}
}

// WithTopologyWarmConnections connects to every node when the map is loaded,
// instead of with the first command for that node. The first commands are then
// faster, at the price of connections that may not be needed.
//
//	client, err := ferricstore.NewTopologyClientFromURLs(
//		[]string{"ferric://node-1:6388", "ferric://node-2:6388"},
//		ferricstore.WithTopologyWarmConnections(true))
func WithTopologyWarmConnections(warm bool) TopologyOption {
	return func(opts *topologyNativeOptions) {
		opts.warmConnections = warm
	}
}

// TopologyNativeExecutor sends each command to the node that leads the shard of
// its key, and learns by itself when a shard moves. It is what
// [NewTopologyClientFromURLs] puts behind a [Client]; build it yourself to look
// at routes.
type TopologyNativeExecutor struct {
	mu        sync.Mutex
	refreshMu sync.Mutex
	eventWG   sync.WaitGroup

	adapters          map[string]*NativeExecutor
	retiringAdapters  map[*NativeExecutor]struct{}
	closed            bool
	endpointPolicy    EndpointPolicy
	endpointValidator func(RoutingEndpoint) bool
	nativeOptions     []NativeOption
	clientOptions     []ClientOption
	seedEndpointKeys  map[string]struct{}
	seedURLByKey      map[string]string
	seedURLs          []string
	lastSuccessfulURL string
	topologyVersion   uint64
	refreshInFlight   *topologyRefresh
	refreshSignals    chan struct{}
	eventContext      context.Context
	cancelEvents      context.CancelFunc
	tls               bool
	topology          *RoutingTopology
	trustedHosts      map[string]struct{}
	warmConnections   bool
	crossShardWrites  CrossShardWritePolicy
}

type topologyRefresh struct {
	done      chan struct{}
	cancel    context.CancelFunc
	err       error
	waiters   int
	abandoned bool
}

var errTopologyClosed = errors.New("ferricstore topology executor is closed")
var errTopologyTransportConflict = errors.New("ferricstore topology native TLS options conflict with the seed URL scheme; select transport with ferric:// or ferrics:// consistently")

// NewTopologyNativeExecutor returns an executor for a cluster. Give at least
// one URL; more let it start while a node is down. All must be ferric:// or all
// ferrics://. It loads the map with the first command.
//
//	cluster, err := ferricstore.NewTopologyNativeExecutor(
//		[]string{"ferric://node-1:6388", "ferric://node-2:6388"})
//	if err != nil {
//		return err
//	}
//	client := ferricstore.NewClientWithExecutor(cluster)
//	defer client.Close()
func NewTopologyNativeExecutor(urls []string, opts ...TopologyOption) (*TopologyNativeExecutor, error) {
	if len(urls) == 0 {
		return nil, errors.New("ferricstore topology executor requires at least one seed URL")
	}
	options := topologyNativeOptions{endpointPolicy: EndpointPolicySeedHosts}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	switch options.endpointPolicy {
	case "", EndpointPolicySeedHosts, EndpointPolicyAny, EndpointPolicyNone:
	default:
		return nil, fmt.Errorf("invalid endpoint policy %q", options.endpointPolicy)
	}
	if options.crossShardWrites != CrossShardWriteReject && options.crossShardWrites != CrossShardWritePerShard {
		return nil, fmt.Errorf("invalid cross-shard write policy %d", options.crossShardWrites)
	}
	seedURLs := make([]string, 0, len(urls))
	seedEndpointKeys := make(map[string]struct{}, len(urls))
	seedURLByKey := make(map[string]string, len(urls))
	tlsEnabled := false
	for index, raw := range urls {
		parsed, err := parseFerricURL(raw)
		if err != nil {
			return nil, err
		}
		normalized := parsed.URL()
		seedURLs = append(seedURLs, normalized)
		if index == 0 {
			tlsEnabled = parsed.TLS
		} else if parsed.TLS != tlsEnabled {
			return nil, errors.New("ferricstore topology executor cannot mix ferric:// and ferrics:// seed URLs")
		}
		key := connectionKeyForEndpoint(parsed.Endpoint(), parsed.TLS)
		if existing, ok := seedURLByKey[key]; ok {
			previous, _ := parseFerricURL(existing)
			if previous.CredentialsSet != parsed.CredentialsSet || previous.Username != parsed.Username || previous.Password != parsed.Password {
				return nil, fmt.Errorf("conflicting credentials for topology seed %s", key)
			}
			continue
		}
		seedEndpointKeys[key] = struct{}{}
		seedURLByKey[key] = normalized
	}
	transportProbe := defaultNativeOptions("127.0.0.1", tlsEnabled)
	applyNativeOptions(&transportProbe, options.nativeOptions...)
	if transportProbe.TLS != tlsEnabled {
		return nil, errTopologyTransportConflict
	}
	exec := &TopologyNativeExecutor{
		adapters:          make(map[string]*NativeExecutor),
		retiringAdapters:  make(map[*NativeExecutor]struct{}),
		endpointPolicy:    options.endpointPolicy,
		endpointValidator: options.endpointValidator,
		nativeOptions:     append([]NativeOption(nil), options.nativeOptions...),
		clientOptions:     append([]ClientOption(nil), options.clientOptions...),
		seedEndpointKeys:  seedEndpointKeys,
		seedURLByKey:      seedURLByKey,
		seedURLs:          seedURLs,
		tls:               tlsEnabled,
		topology:          emptyRoutingTopology(),
		trustedHosts:      normalizedStringSet(options.trustedHosts),
		warmConnections:   options.warmConnections,
		crossShardWrites:  options.crossShardWrites,
		refreshSignals:    make(chan struct{}, 1),
	}
	exec.eventContext, exec.cancelEvents = context.WithCancel(context.Background())
	exec.nativeOptions = append(exec.nativeOptions, withNativeEventSubscription(
		[]string{"TOPOLOGY_CHANGED"}, exec.handleNativeManagementEvent,
	))
	exec.eventWG.Add(1)
	go exec.topologyEventRefreshLoop()
	return exec, nil
}

// NewTopologyClientFromURLs returns a client for a cluster, which talks to the
// right node for each key and follows it after a failover. Give the URLs of two
// or more nodes, so that the client can start while one is down. For a single
// server use [NewClientFromURL].
//
//	client, err := ferricstore.NewTopologyClientFromURLs([]string{
//		"ferric://node-1:6388",
//		"ferric://node-2:6388",
//		"ferric://node-3:6388",
//	}, ferricstore.WithTopologyClientOptions(ferricstore.WithCodec(ferricstore.JSONCodec{})))
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
// A Flow lives on the node of its partition, so a command that names the
// partition goes there directly.
func NewTopologyClientFromURLs(urls []string, opts ...TopologyOption) (*Client, error) {
	exec, err := NewTopologyNativeExecutor(urls, opts...)
	if err != nil {
		return nil, err
	}
	client := NewClientWithExecutor(exec, exec.clientOptions...)
	client.closer = exec.Close
	return client, nil
}

// Do sends one command to the node that owns its key. A command without a key
// goes to any node, and one whose keys live on several shards is split when it
// only reads, or refused.
//
//	cluster, err := ferricstore.NewTopologyNativeExecutor([]string{"ferric://node-1:6388"})
//	if err != nil {
//		return err
//	}
//	defer cluster.Close()
//	reply, err := cluster.Do(ctx, "GET", "order:1001")
func (e *TopologyNativeExecutor) Do(ctx context.Context, args ...any) (any, error) {
	return e.doUnlocked(ctx, args...)
}

func (e *TopologyNativeExecutor) doUnlocked(ctx context.Context, args ...any) (any, error) {
	if err := e.assertOpen(); err != nil {
		return nil, err
	}
	if name, mutates := connectionStateMutationCommand(args); mutates {
		return nil, fmt.Errorf("%s is connection-local and cannot be applied safely to a topology executor", name)
	}
	if name, keys, ok := safeScatterCommand(args); ok && len(keys) > 0 {
		requestContext, hasRequestContext := topologyRequestContext(args)
		return e.scatterCommandWithContext(ctx, name, keys, requestContext, hasRequestContext)
	}
	routeData, err := e.routeData(ctx, args)
	if err != nil {
		return nil, err
	}
	if routeData == nil {
		return e.controlDo(ctx, args...)
	}
	var operationCtx context.Context
	var cancel context.CancelFunc
	for rerouteAttempt := 0; ; rerouteAttempt++ {
		adapter, err := e.adapterForTopologyRoute(routeData.route, routeData.snapshot)
		if err != nil {
			return nil, err
		}
		if operationCtx == nil {
			operationCtx, cancel = nativeContextWithBudget(ctx, adapter.opts.Timeout, routeData.command.budget)
			if cancel != nil {
				defer cancel()
			}
		}
		value, err := adapter.doNativeCommandOnLane(operationCtx, routeData.command, routeData.route.LaneID)
		if err == nil {
			return value, err
		}
		if routeData.command.replayPolicy == nativeReplayNever {
			e.refreshRouteWithoutReplay(operationCtx, err, rerouteAttempt)
			return value, err
		}
		retry, retryErr := e.refreshAndCanRetrySafeReroute(operationCtx, err, rerouteAttempt)
		if retryErr != nil {
			return nil, fmt.Errorf("%s retry backoff: %w", routeData.command.name, retryErr)
		}
		if !retry {
			return value, err
		}
		routeData, err = e.routeData(operationCtx, args)
		if err != nil {
			return nil, err
		}
		if routeData == nil {
			return nil, errTopologyStaleRoute
		}
	}
}

func (e *TopologyNativeExecutor) routeWithRefresh(ctx context.Context, key any) (RoutingRoute, error) {
	route, _, err := e.routeWithRefreshSnapshot(ctx, key)
	return route, err
}

// Close closes the connections to all nodes; every later command fails.
func (e *TopologyNativeExecutor) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	if e.cancelEvents != nil {
		e.cancelEvents()
	}
	adapterSet := make(map[*NativeExecutor]struct{}, len(e.adapters)+len(e.retiringAdapters))
	for _, adapter := range e.adapters {
		adapterSet[adapter] = struct{}{}
	}
	for adapter := range e.retiringAdapters {
		adapterSet[adapter] = struct{}{}
	}
	e.adapters = make(map[string]*NativeExecutor)
	e.retiringAdapters = make(map[*NativeExecutor]struct{})
	e.mu.Unlock()

	var firstErr error
	for adapter := range adapterSet {
		if err := adapter.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	e.eventWG.Wait()
	return firstErr
}

func (e *TopologyNativeExecutor) handleNativeManagementEvent(value nativeServerEvent) {
	event, err := nativeEventFromServerValue(value)
	if err != nil || !strings.EqualFold(event.Name, "TOPOLOGY_CHANGED") {
		return
	}
	select {
	case e.refreshSignals <- struct{}{}:
	default:
	}
}

func (e *TopologyNativeExecutor) topologyEventRefreshLoop() {
	defer e.eventWG.Done()
	ctx := e.eventContext
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.refreshSignals:
		}

		// If an event arrives while a SHARDS request is already in flight, wait
		// for that snapshot and then fetch once more. The event can describe a
		// change newer than the response currently being installed.
		e.refreshMu.Lock()
		flight := e.refreshInFlight
		e.refreshMu.Unlock()
		if flight != nil {
			select {
			case <-flight.done:
			case <-ctx.Done():
				return
			}
		}
		if ctx.Err() == nil {
			_ = e.RefreshTopology(ctx)
		}
	}
}

// Route tells which node owns key, from the map the client holds now. It sends
// nothing, and fails before the first command or
// [TopologyNativeExecutor.RefreshTopology] has loaded the map.
//
//	cluster, err := ferricstore.NewTopologyNativeExecutor([]string{"ferric://node-1:6388"})
//	if err != nil {
//		return err
//	}
//	defer cluster.Close()
//	if err := cluster.RefreshTopology(ctx); err != nil {
//		return err
//	}
//	route, err := cluster.Route("order:1001")
//	if err != nil {
//		return err
//	}
//	fmt.Println(route.LeaderNode)
func (e *TopologyNativeExecutor) Route(key any) (RoutingRoute, error) {
	for range maxTopologyPlanningAttempts {
		snapshot, err := e.captureRoutingTopology()
		if err != nil {
			return RoutingRoute{}, err
		}
		route, err := e.routeInSnapshot(snapshot, key)
		if err != nil {
			return RoutingRoute{}, err
		}
		if e.routingSnapshotCurrent(snapshot) {
			return route, nil
		}
	}
	return RoutingRoute{}, errTopologyStaleRoute
}

func (e *TopologyNativeExecutor) routeData(ctx context.Context, args []any) (*topologyRouteData, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	refreshed := false
	for range maxTopologyPlanningAttempts {
		snapshot, err := e.captureRoutingTopology()
		if err != nil {
			return nil, err
		}
		routeData, err := e.routeDataInSnapshot(args, snapshot)
		if err != nil {
			var lookupErr *topologyRouteLookupError
			if !errors.As(err, &lookupErr) || refreshed {
				return nil, err
			}
			if refreshErr := e.refreshTopologyAtVersion(ctx, snapshot.version); refreshErr != nil {
				return nil, refreshErr
			}
			refreshed = true
			continue
		}
		if e.routingSnapshotCurrent(snapshot) {
			return routeData, nil
		}
	}
	return nil, errTopologyStaleRoute
}
