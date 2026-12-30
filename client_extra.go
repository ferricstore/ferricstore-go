package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Type returns what a key holds: "string", "hash", "list", "set", "zset",
// "stream", or "none" when it does not exist. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
//
//	kind, err := client.Type(ctx, "cart:17")
//	if err != nil {
//		return err
//	}
//	if kind != "hash" && kind != "none" {
//		return fmt.Errorf("cart:17 is a %s, not a cart", kind)
//	}
func (c *Client) Type(ctx context.Context, key string) (string, error) {
	value, err := c.typedReply(ctx, "TYPE", key)
	return responseString(value, err)
}

// RandomKey returns the name of any one key, to look at what a store holds. A
// store without keys gives [ErrNil]. Legacy command, kept for compatibility:
// ferricstore2 does not support it.
//
//	key, err := client.RandomKey(ctx)
//	if errors.Is(err, ferricstore.ErrNil) {
//		fmt.Println("the store is empty")
//	}
//	_ = key
func (c *Client) RandomKey(ctx context.Context) (string, error) {
	value, err := c.typedReply(ctx, "RANDOMKEY")
	return responseString(value, err)
}

// Scan starts to walk over all keys in small steps, without holding up the
// server the way [Client.Keys] does. match is a pattern such as "session:*", or
// empty for all; count is about how many keys one step looks at, and nil takes
// the server's default.
//
//	page := 100
//	reply, err := client.Scan(ctx, 0, "session:*", &page)
//	if err != nil {
//		return err
//	}
//	step := reply.([]any) // the next cursor, then the keys
//	fmt.Println(len(step[1].([]any)), "keys in this step")
//
// The cursor that comes back is text, so continue with [Client.ScanCursor].
// Legacy command, kept for compatibility: ferricstore2 does not support it.
func (c *Client) Scan(ctx context.Context, cursor int64, match string, count *int) (any, error) {
	return c.scanCursor(ctx, cursor, match, count)
}

// ScanCursor continues [Client.Scan] with the cursor of the previous step, in
// the form the server returned it. The walk is over when the cursor is "0". A
// key written during the walk may be missing, and one key can come twice.
//
//	var cursor any = "0"
//	for {
//		reply, err := client.ScanCursor(ctx, cursor, "session:*", nil)
//		if err != nil {
//			return err
//		}
//		step := reply.([]any)
//		for _, key := range step[1].([]any) {
//			fmt.Printf("%s\n", key)
//		}
//		cursor = step[0]
//		if string(cursor.([]byte)) == "0" {
//			break
//		}
//	}
func (c *Client) ScanCursor(ctx context.Context, cursor any, match string, count *int) (any, error) {
	return c.scanCursor(ctx, cursor, match, count)
}

func (c *Client) scanCursor(ctx context.Context, cursor any, match string, count *int) (any, error) {
	normalizedCursor, err := normalizeScanCursor(cursor, false)
	if err != nil {
		return nil, err
	}
	if err := validateScanCount(count); err != nil {
		return nil, err
	}
	args := []any{"SCAN", normalizedCursor}
	if match != "" {
		args = append(args, "MATCH", match)
	}
	appendScanCount(&args, count)
	value, err := c.typedReply(ctx, args...)
	return decodeKeyScan(value, err)
}

// DBSize returns how many keys the server holds. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
//
//	before, err := client.DBSize(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(before, "keys")
func (c *Client) DBSize(ctx context.Context) (int64, error) {
	value, err := c.typedReply(ctx, "DBSIZE")
	return nonNegativeInt64Response("DBSIZE", value, err)
}

// Keys returns every key that matches a pattern, where * stands for any text
// and "" for all keys. It reads the whole answer into memory, so use it on a
// small store or with a narrow prefix, and [Client.Scan] otherwise. Legacy
// command, kept for compatibility: ferricstore2 does not support it.
//
//	keys, err := client.Keys(ctx, "session:user-42:*")
func (c *Client) Keys(ctx context.Context, pattern string) ([]string, error) {
	value, err := c.typedReply(ctx, "KEYS", pattern)
	return stringArray(value, err)
}

// Unlink removes keys and returns how many existed. It is the same as
// [Client.Delete]. Legacy command, kept for compatibility: ferricstore2 does not
// support it.
//
//	removed, err := client.Unlink(ctx, "cart:17", "cart:18")
func (c *Client) Unlink(ctx context.Context, keys ...string) (int64, error) {
	return c.keyWrite(ctx, "UNLINK", keys...)
}

// Delete removes keys of any type and returns how many existed. No keys is no
// error and returns 0. On a cluster the keys of one call must live on one
// shard, unless [WithTopologyCrossShardWritePolicy] allows more. Legacy
// command, kept for compatibility: ferricstore2 does not support it.
//
//	removed, err := client.Delete(ctx, "{cart:17}:items", "{cart:17}:total")
//	if err != nil {
//		return err
//	}
//	fmt.Println(removed, "keys removed")
func (c *Client) Delete(ctx context.Context, keys ...string) (int64, error) {
	return c.keyWrite(ctx, "DEL", keys...)
}

func (c *Client) keyWrite(ctx context.Context, command string, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	args := []any{command}
	for _, key := range keys {
		args = append(args, key)
	}
	value, err := c.typedReply(ctx, args...)
	return keyValueCountResponse(command, len(keys), value, err)
}

// Rename gives a key another name and overwrites a key that has the new name. A
// missing key is an error, "no such key". It works for keys of every type, and
// both names must share a hash slot. Legacy command, kept for compatibility:
// ferricstore2 does not support it.
//
//	// Build the new list aside, then put it in place at once.
//	if err := client.KV().Set(ctx, "{prices}:next", "..."); err != nil {
//		return err
//	}
//	err := client.Rename(ctx, "{prices}:next", "{prices}:current")
func (c *Client) Rename(ctx context.Context, key, newKey string) error {
	return c.typedStatus(ctx, "RENAME", key, newKey)
}

// RenameNX is [Client.Rename] that does nothing and returns false when the new
// name is taken.
//
//	_ = client.KV().Set(ctx, "{draft:9}:text", "Dear customer")
//	published, err := client.RenameNX(ctx, "{draft:9}:text", "{draft:9}:published")
//	if err == nil && !published {
//		fmt.Println("this draft was published before")
//	}
func (c *Client) RenameNX(ctx context.Context, key, newKey string) (bool, error) {
	value, err := c.typedReply(ctx, "RENAMENX", key, newKey)
	return responseBool(value, err)
}

// Copy duplicates a key of any type. Without replace it returns false when the
// destination exists; it also returns false when the source is missing. Both
// names must share a hash slot. Legacy command, kept for compatibility:
// ferricstore2 does not support it.
//
//	copied, err := client.Copy(ctx, "{prices}:current", "{prices}:backup", true)
func (c *Client) Copy(ctx context.Context, source, destination string, replace bool) (bool, error) {
	args := []any{"COPY", source, destination}
	if replace {
		args = append(args, "REPLACE")
	}
	value, err := c.typedReply(ctx, args...)
	return responseBool(value, err)
}

// Ping checks that the server answers, and that the password is right. It
// returns "PONG", or the message you give. It fits a readiness check.
//
//	ready, cancel := context.WithTimeout(ctx, 2*time.Second)
//	defer cancel()
//	if _, err := client.Ping(ready); err != nil {
//		return fmt.Errorf("not ready: %w", err)
//	}
func (c *Client) Ping(ctx context.Context, message ...string) (string, error) {
	if len(message) > 1 {
		return "", errors.New("PING accepts at most one message")
	}
	args := []any{"PING"}
	if len(message) > 0 {
		args = append(args, message[0])
	}
	value, err := c.typedReply(ctx, args...)
	return responseString(value, err)
}

// Echo returns the message, which tests that text of your choice arrives
// unchanged. Use [Client.Ping] for a health check. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
//
//	reply, err := client.Echo(ctx, "żółć")
func (c *Client) Echo(ctx context.Context, message string) (string, error) {
	value, err := c.typedReply(ctx, "ECHO", message)
	return responseString(value, err)
}

// ServerInfo returns facts about the server as a map, such as
// "ferricstore_version" and "uptime_in_seconds". A section limits it: server,
// clients, memory, keyspace, stats, persistence, replication, cpu, raft,
// bitcask, ferricstore, or all. Legacy command, kept for compatibility:
// ferricstore2 does not support it.
//
//	info, err := client.ServerInfo(ctx, "server")
//	if err != nil {
//		return err
//	}
//	fmt.Println(info["ferricstore_version"], info["uptime_in_seconds"])
func (c *Client) ServerInfo(ctx context.Context, section ...string) (map[string]any, error) {
	if len(section) > 1 {
		return nil, errors.New("INFO accepts at most one section")
	}
	args := []any{"INFO"}
	if len(section) > 0 && section[0] != "" {
		args = append(args, section[0])
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	return kvResponse(value)
}

// FlushDB deletes every key of the server. Use it only in tests. mode may be
// "", "ASYNC" or "SYNC", and all three wait until the keys are gone. Legacy
// command, kept for compatibility: ferricstore2 does not support it.
//
//	if os.Getenv("APP_ENV") != "test" {
//		return errors.New("refusing to empty a real store")
//	}
//	err := client.FlushDB(ctx, "")
func (c *Client) FlushDB(ctx context.Context, mode string) error {
	args := []any{"FLUSHDB"}
	if mode != "" {
		args = append(args, mode)
	}
	return c.typedStatus(ctx, args...)
}

// FlushAll is the same as [Client.FlushDB], because the server has one
// database.
//
//	err := client.FlushAll(ctx, "") // in a test, before each case
func (c *Client) FlushAll(ctx context.Context, mode string) error {
	args := []any{"FLUSHALL"}
	if mode != "" {
		args = append(args, mode)
	}
	return c.typedStatus(ctx, args...)
}

// CommandInfo describes commands: name, number of arguments, flags, and where
// the keys are. An unknown command gives nil at its position. Legacy command,
// kept for compatibility: ferricstore2 does not support it.
//
//	details, err := client.CommandInfo(ctx, "GET", "FLOW.CREATE")
func (c *Client) CommandInfo(ctx context.Context, names ...string) (any, error) {
	args := []any{"COMMAND", "INFO"}
	for _, name := range names {
		args = append(args, name)
	}
	return c.typedReply(ctx, args...)
}

// CommandCount returns how many commands the server knows. Legacy command, kept
// for compatibility: ferricstore2 does not support it.
//
//	count, err := client.CommandCount(ctx)
func (c *Client) CommandCount(ctx context.Context) (int64, error) {
	value, err := c.typedReply(ctx, "COMMAND", "COUNT")
	return nonNegativeInt64Response("COMMAND COUNT", value, err)
}

// CommandList returns the names of all commands the server knows, in lower
// case. Use it to find out whether a server has a command before you depend on
// it. Legacy command, kept for compatibility: ferricstore2 does not support it.
//
//	names, err := client.CommandList(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(slices.Contains(names, "flow.release"))
func (c *Client) CommandList(ctx context.Context) ([]string, error) {
	value, err := c.typedReply(ctx, "COMMAND", "LIST")
	return stringArray(value, err)
}

// CommandDocs returns pairs of a command name and a list with its one-line
// summary. Legacy command, kept for compatibility: ferricstore2 does not
// support it.
//
//	docs, err := client.CommandDocs(ctx, "GET")
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s\n", docs) // [get [Returns the string value of a key.]]
func (c *Client) CommandDocs(ctx context.Context, names ...string) (any, error) {
	args := []any{"COMMAND", "DOCS"}
	for _, name := range names {
		args = append(args, name)
	}
	return c.typedReply(ctx, args...)
}

// CommandGetKeys returns which arguments of a command are keys, which a proxy
// or a permission check needs to know. Legacy command, kept for compatibility:
// ferricstore2 does not support it.
//
//	keys, err := client.CommandGetKeys(ctx, "MSET", "a", 1, "b", 2)
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s\n", keys) // [a b]
func (c *Client) CommandGetKeys(ctx context.Context, command ...any) (any, error) {
	args := []any{"COMMAND", "GETKEYS"}
	args = append(args, command...)
	return c.typedReply(ctx, args...)
}

// ConfigGet returns the server settings whose names match a pattern, as a flat
// list of name, value, name, value. Legacy command, kept for compatibility:
// ferricstore2 does not support it.
//
//	settings, err := client.ConfigGet(ctx, "slowlog-*")
//	if err != nil {
//		return err
//	}
//	pairs := settings.([]any)
//	for index := 0; index+1 < len(pairs); index += 2 {
//		fmt.Printf("%s = %s\n", pairs[index], pairs[index+1])
//	}
func (c *Client) ConfigGet(ctx context.Context, pattern string) (any, error) {
	return c.typedReply(ctx, "CONFIG", "GET", pattern)
}

// ConfigSet changes a server setting while the server runs. The change is lost
// at the next restart unless you call [Client.ConfigRewrite]. Some settings can
// only be read, and those give an error. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
//
//	// Log every command that takes longer than 20 ms; the unit is microseconds.
//	err := client.ConfigSet(ctx, "slowlog-log-slower-than", "20000")
func (c *Client) ConfigSet(ctx context.Context, parameter, value string) error {
	return c.typedStatus(ctx, "CONFIG", "SET", parameter, value)
}

// ConfigResetStat sets the counters of the server to 0 and empties the slow
// log, to measure from now on. Legacy command, kept for compatibility:
// ferricstore2 does not support it.
//
//	// before a load test
//	err := client.ConfigResetStat(ctx)
func (c *Client) ConfigResetStat(ctx context.Context) error {
	return c.typedStatus(ctx, "CONFIG", "RESETSTAT")
}

// ConfigRewrite saves changes made with [Client.ConfigSet], so that they
// survive a restart. Legacy command, kept for compatibility: ferricstore2 does
// not support it.
//
//	if err := client.ConfigSet(ctx, "slowlog-log-slower-than", "20000"); err != nil {
//		return err
//	}
//	err := client.ConfigRewrite(ctx)
func (c *Client) ConfigRewrite(ctx context.Context) error {
	return c.typedStatus(ctx, "CONFIG", "REWRITE")
}

// ClientSetName names the connection for the server's list of clients. The name
// is lost when the client connects again, so [WithNativeClientName] is the
// better way. Legacy command, kept for compatibility: ferricstore2 does not
// support it.
//
//	err := client.ClientSetName(ctx, "invoice-import")
func (c *Client) ClientSetName(ctx context.Context, name string) error {
	return c.typedStatus(ctx, "CLIENT", "SETNAME", name)
}

// ClientInfo returns what the server knows about this connection: "id", "addr",
// "name" and "age". Legacy command, kept for compatibility: ferricstore2 does
// not support it.
//
//	info, err := client.ClientInfo(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(info["id"], info["name"])
func (c *Client) ClientInfo(ctx context.Context) (map[string]any, error) {
	value, err := c.typedReply(ctx, "CLIENT", "INFO")
	if err != nil {
		return nil, err
	}
	return clientInfoResponse(value)
}

// ACL sends an ACL subcommand that has no method of its own, and returns the
// plain reply. Needs an administrator.
//
//	categories, err := client.ACL(ctx, "CAT")
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s\n", categories)
func (c *Client) ACL(ctx context.Context, subcommand string, args ...any) (any, error) {
	command := []any{"ACL", subcommand}
	command = append(command, args...)
	return c.typedReply(ctx, command...)
}

// ACLSetUser creates a user or changes one, for a service that should see only
// its own keys and commands. Rules apply in order: "on" and "off", ">password",
// "+@read" or "-@admin" for groups of commands, "+get" for one, "~orders:*" for
// keys and "&orders:*" for pub/sub channels. Rules you leave out stay as they
// are.
//
//	err := client.ACLSetUser(ctx, "reports",
//		"on",
//		">"+os.Getenv("REPORTS_PASSWORD"),
//		"-@all", "+@read", // may read
//		"~report:*", // and only these keys
//	)
//
// A new user can do nothing until you allow it. Call [Client.ACLSave] to keep
// the change after a restart. Needs an administrator.
func (c *Client) ACLSetUser(ctx context.Context, username string, rules ...string) error {
	args := make([]any, 0, 3+len(rules))
	args = append(args, "ACL", "SETUSER", username)
	for _, rule := range rules {
		args = append(args, rule)
	}
	return c.typedStatus(ctx, args...)
}

// ACLDelUser deletes a user; its open connections lose their rights. It returns
// 1 when the user existed. A user that does not exist gives 0. Needs an
// administrator.
//
//	_, err := client.ACLDelUser(ctx, "reports")
func (c *Client) ACLDelUser(ctx context.Context, username string) (int64, error) {
	value, err := c.ACL(ctx, "DELUSER", username)
	return boundedCountResponse("ACL DELUSER", 1, value, err)
}

// ACLGetUser returns the rights of one user: "enabled", "keys", "rules" and
// hashes as "passwords". An unknown user gives an error. Needs an
// administrator.
//
//	user, err := client.ACLGetUser(ctx, "reports")
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s\n", user["keys"]) // ~report:*
func (c *Client) ACLGetUser(ctx context.Context, username string) (map[string]any, error) {
	value, err := c.ACL(ctx, "GETUSER", username)
	if err != nil {
		return nil, err
	}
	return nativeMap(value)
}

// ACLList returns one line for each user with its rules. The lines can contain
// password hashes, so do not log them. Needs an administrator.
//
//	users, err := client.ACLList(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(len(users), "users")
func (c *Client) ACLList(ctx context.Context) ([]string, error) {
	value, err := c.ACL(ctx, "LIST")
	return stringArray(value, err)
}

// ACLSave writes the users to the server's ACL file, from which they come back
// after a restart. Needs an administrator.
//
//	if err := client.ACLSetUser(ctx, "reports", "on", ">"+password, "+@read", "~report:*"); err != nil {
//		return err
//	}
//	err := client.ACLSave(ctx)
func (c *Client) ACLSave(ctx context.Context) error {
	return c.typedStatus(ctx, "ACL", "SAVE")
}

// ACLWhoAmI returns the user this client is signed in as, "default" when it
// gave no name.
//
//	name, err := client.ACLWhoAmI(ctx)
//	if err != nil {
//		return err
//	}
//	if name == "default" {
//		slog.Warn("this service runs with the default user")
//	}
func (c *Client) ACLWhoAmI(ctx context.Context) (string, error) {
	value, err := c.ACL(ctx, "WHOAMI")
	return responseString(value, err)
}

// ACLLoad replaces the users with those in the server's ACL file, and drops
// changes that were not saved. Needs an administrator.
//
//	// someone changed the ACL file by hand
//	err := client.ACLLoad(ctx)
func (c *Client) ACLLoad(ctx context.Context) error {
	return c.typedStatus(ctx, "ACL", "LOAD")
}

// Capabilities tells which optional parts this server has, as a map from name
// to true or false, such as "acl_management", "quota_management" and
// "telemetry". Ask it before you call a method that not every server has.
//
//	features, err := client.Capabilities(ctx)
//	if err != nil {
//		return err
//	}
//	if features["quota_management"] == true {
//		_, err = client.SetQuota(ctx, "tenant:acme", map[string]any{"max_keys": 1_000_000})
//	}
func (c *Client) Capabilities(ctx context.Context) (map[string]any, error) {
	value, err := c.typedReply(ctx, "FERRICSTORE.CAPABILITIES")
	if err != nil {
		return nil, err
	}
	return normalizedAdminMap(value)
}

// EnsureNamespace creates a namespace, a key prefix that is managed as one
// unit, or changes the attributes of an existing one. Attribute names are sent
// in capital letters, and nil values are left out. Only servers whose
// [Client.Capabilities] say "namespace_management" have it; others answer
// "unsupported management command".
//
//	_, err := client.EnsureNamespace(ctx, "tenant:acme", map[string]any{"owner": "team-billing"})
func (c *Client) EnsureNamespace(ctx context.Context, prefix string, attrs map[string]any) (any, error) {
	args := []any{"FERRICSTORE.NAMESPACE", "ENSURE", prefix}
	pairs, err := managementPairArgs(attrs)
	if err != nil {
		return nil, err
	}
	args = append(args, pairs...)
	value, err := c.typedReply(ctx, args...)
	return normalizeAdminResult(value, err)
}

// GetNamespace returns the attributes of one namespace. It needs
// "namespace_management" in [Client.Capabilities].
//
//	namespace, err := client.GetNamespace(ctx, "tenant:acme")
func (c *Client) GetNamespace(ctx context.Context, prefix string) (any, error) {
	value, err := c.typedReply(ctx, "FERRICSTORE.NAMESPACE", "GET", prefix)
	return normalizeAdminResult(value, err)
}

// ListNamespaces returns all namespaces. It needs "namespace_management" in
// [Client.Capabilities].
//
//	namespaces, err := client.ListNamespaces(ctx)
func (c *Client) ListNamespaces(ctx context.Context) (any, error) {
	value, err := c.typedReply(ctx, "FERRICSTORE.NAMESPACE", "LIST")
	return normalizeAdminResult(value, err)
}

// DeleteNamespace removes a namespace. It needs "namespace_management" in
// [Client.Capabilities].
//
//	_, err := client.DeleteNamespace(ctx, "tenant:acme")
func (c *Client) DeleteNamespace(ctx context.Context, prefix string) (any, error) {
	value, err := c.typedReply(ctx, "FERRICSTORE.NAMESPACE", "DELETE", prefix)
	return normalizeAdminResult(value, err)
}

// SetQuota limits what one namespace may use, for example its keys or bytes.
// The names in quotaSpec are sent in capital letters. It needs
// "quota_management" in [Client.Capabilities]. To limit the cost or the speed
// of Flows, see [Client.BudgetReserve] and [Client.LimitLease] instead.
//
//	_, err := client.SetQuota(ctx, "tenant:acme", map[string]any{"max_keys": 1_000_000})
func (c *Client) SetQuota(ctx context.Context, namespace string, quotaSpec map[string]any) (any, error) {
	args := []any{"FERRICSTORE.QUOTA", "SET", namespace}
	pairs, err := managementPairArgs(quotaSpec)
	if err != nil {
		return nil, err
	}
	args = append(args, pairs...)
	value, err := c.typedReply(ctx, args...)
	return normalizeAdminResult(value, err)
}

// GetQuota returns the limits set with [Client.SetQuota]. It needs
// "quota_management" in [Client.Capabilities].
//
//	quota, err := client.GetQuota(ctx, "tenant:acme")
func (c *Client) GetQuota(ctx context.Context, namespace string) (any, error) {
	value, err := c.typedReply(ctx, "FERRICSTORE.QUOTA", "GET", namespace)
	return normalizeAdminResult(value, err)
}

// QuotaUsage returns how much of its quota a namespace uses, under "usage".
// Numbers the server does not measure are nil. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
//
//	usage, err := client.QuotaUsage(ctx, "tenant:acme")
func (c *Client) QuotaUsage(ctx context.Context, namespace string) (any, error) {
	value, err := c.typedReply(ctx, "FERRICSTORE.QUOTA", "USAGE", namespace)
	return normalizeAdminResult(value, err)
}

// ClusterInfo returns "capabilities" and "health" of the server in one call,
// for a dashboard. Legacy command, kept for compatibility: ferricstore2 does
// not support it.
//
//	info, err := client.ClusterInfo(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(info["health"])
func (c *Client) ClusterInfo(ctx context.Context) (map[string]any, error) {
	value, err := c.typedReply(ctx, "FERRICSTORE.TELEMETRY", "CLUSTER_INFO")
	if err != nil {
		return nil, err
	}
	return normalizedAdminMap(value)
}

// NamespaceUsage returns the use of one key prefix: "keys", "bytes",
// "flow_count" and "ops_per_sec", each nil when the server does not measure it.
// Legacy command, kept for compatibility: ferricstore2 does not support it.
//
//	usage, err := client.NamespaceUsage(ctx, "tenant:acme")
//	if err != nil {
//		return err
//	}
//	fmt.Println(usage["keys"])
func (c *Client) NamespaceUsage(ctx context.Context, prefix string) (map[string]any, error) {
	value, err := c.typedReply(ctx, "FERRICSTORE.TELEMETRY", "NAMESPACE_USAGE", prefix)
	if err != nil {
		return nil, err
	}
	return normalizedAdminMap(value)
}

// TelemetryFlowQuery sends the old command FERRICSTORE.TELEMETRY FLOW_QUERY.
//
//	flows, err := client.TelemetryFlowQuery(ctx, map[string]any{"type": "email"})
//
// Deprecated: ferricstore2 and embedded nodes do not support
// FERRICSTORE.TELEMETRY. Use [Client.FlowQuery], which runs FLOW.QUERY (FQL1).
func (c *Client) TelemetryFlowQuery(ctx context.Context, attrs map[string]any) ([]any, error) {
	args := []any{"FERRICSTORE.TELEMETRY", "FLOW_QUERY"}
	pairs, err := managementPairArgs(attrs)
	if err != nil {
		return nil, err
	}
	args = append(args, pairs...)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	return adminArrayResponse(value)
}

// FlowHistory sends the old command FERRICSTORE.TELEMETRY FLOW_HISTORY.
//
//	events, err := client.FlowHistory(ctx, "order-1001", nil)
//
// Deprecated: ferricstore2 and embedded nodes do not support
// FERRICSTORE.TELEMETRY. Use [Client.History], which runs FLOW.HISTORY.
func (c *Client) FlowHistory(ctx context.Context, id string, attrs map[string]any) ([]any, error) {
	args := []any{"FERRICSTORE.TELEMETRY", "FLOW_HISTORY", id}
	pairs, err := managementPairArgs(attrs)
	if err != nil {
		return nil, err
	}
	args = append(args, pairs...)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	return adminArrayResponse(value)
}

func managementPairArgs(pairs map[string]any) ([]any, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	values := make(map[string]any, len(pairs))
	for key, value := range pairs {
		if value == nil {
			continue
		}
		key = strings.ToUpper(strings.TrimSpace(key))
		if key == "" {
			return nil, errors.New("management option name must be non-empty")
		}
		if _, exists := values[key]; exists {
			return nil, fmt.Errorf("management option %q is duplicated after normalization", key)
		}
		values[key] = value
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	args := make([]any, 0, len(keys)*2)
	for _, key := range keys {
		args = append(args, key, values[key])
	}
	return args, nil
}
