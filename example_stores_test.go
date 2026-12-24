package ferricstore_test

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

// A page is built once a minute and served from memory in between.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleKeyValueStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	if err := client.KV().SetEX(ctx, "kv:page:home", 60, "<h1>Welcome</h1>"); err != nil {
		log.Fatal(err)
	}
	page, err := client.KV().Get(ctx, "kv:page:home")
	if err != nil {
		log.Fatal(err)
	}
	if page == nil {
		fmt.Println("not there, or its minute is over: build it again")
	}
	fmt.Printf("%s\n", page)

	views, err := client.KV().Incr(ctx, "kv:page:home:views")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("views:", views)

	// Prints:
	// <h1>Welcome</h1>
	// views: 1
}

// A user's profile: one key, a field for each thing you change by itself.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleHashStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	for field, value := range map[string]string{"name": "Ann", "plan": "pro"} {
		if _, err := client.Hash().Set(ctx, "hash:user:7", field, value); err != nil {
			log.Fatal(err)
		}
	}
	if _, err := client.Hash().IncrBy(ctx, "hash:user:7", "logins", 1); err != nil {
		log.Fatal(err)
	}
	plan, err := client.Hash().Get(ctx, "hash:user:7", "plan")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\n", plan)

	// Prints:
	// pro
}

// The last things a visitor looked at, newest first, never more than three.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleListStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	for _, product := range []string{"lamp", "chair", "desk", "shelf"} {
		if _, err := client.ListStore().LPush(ctx, "list:seen:user-7", product); err != nil {
			log.Fatal(err)
		}
	}
	if err := client.ListStore().Trim(ctx, "list:seen:user-7", 0, 2); err != nil {
		log.Fatal(err)
	}
	seen, err := client.ListStore().Range(ctx, "list:seen:user-7", 0, -1)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\n", seen)

	// Prints:
	// [shelf desk chair]
}

// Who has voted already? A set holds every name once.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleSetStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	for _, voter := range []string{"ann", "bob", "ann"} {
		added, err := client.SetStore().Add(ctx, "set:poll:4:voters", voter)
		if err != nil {
			log.Fatal(err)
		}
		if added == 0 {
			fmt.Println(voter, "has voted before")
		}
	}

	// Prints:
	// ann has voted before
}

// A leaderboard: the server keeps the players in the order of their points.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleSortedSetStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	_, err := client.SortedSet().Add(ctx, "zset:chess",
		ferricstore.ZAddMember{Score: 1510, Member: "ann"},
		ferricstore.ZAddMember{Score: 1490, Member: "bob"},
		ferricstore.ZAddMember{Score: 1620, Member: "cem"},
	)
	if err != nil {
		log.Fatal(err)
	}
	best, err := client.SortedSet().RevRange(ctx, "zset:chess", 0, 1)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\n", best)

	// Prints:
	// [cem ann]
}

// Every sign-in is written to a stream. An auditor's program reads them at its
// own pace and says which ones it has dealt with.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleStreamStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	// "0": from the first entry on. The group remembers what was read.
	if err := client.Stream().GroupCreate(ctx, "stream:sign-ins", "audit", "0", true); err != nil {
		log.Fatal(err)
	}
	id, err := client.Stream().Add(ctx, "stream:sign-ins", "*", map[string]any{"user": "ann"})
	if err != nil {
		log.Fatal(err)
	}

	_, err = client.Stream().ReadGroup(ctx, ferricstore.StreamReadGroupOptions{
		Group: "audit", Consumer: "auditor-1", Count: ferricstore.Int(10),
		Streams: []ferricstore.StreamRef{{Key: "stream:sign-ins", ID: ">"}},
	})
	if err != nil {
		log.Fatal(err)
	}
	done, err := client.Stream().Ack(ctx, "stream:sign-ins", "audit", id)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("dealt with", done)

	// Prints:
	// dealt with 1
}

// One bit for each day a user came: a year takes 46 bytes.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleBitmapStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	for _, dayOfYear := range []int64{3, 4, 90} {
		if _, err := client.Bitmap().SetBit(ctx, "bitmap:visits:user-7:2026", dayOfYear, 1); err != nil {
			log.Fatal(err)
		}
	}
	days, err := client.Bitmap().Count(ctx, "bitmap:visits:user-7:2026")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("came on", days, "days")

	// Prints:
	// came on 3 days
}

// How many different visitors did the page have? The answer is near enough,
// and the key stays at a few kilobytes for a million of them.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleHyperLogLogStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	if _, err := client.HyperLogLog().Add(ctx, "hll:visitors", "ann", "bob", "ann"); err != nil {
		log.Fatal(err)
	}
	visitors, err := client.HyperLogLog().Count(ctx, "hll:visitors")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("about", visitors, "visitors")

	// Prints:
	// about 2 visitors
}

// Which shops are within five kilometres of the customer?
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleGeoStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	if _, err := client.Geo().Add(ctx, "geo:shops", 13.4050, 52.5200, "berlin-mitte"); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Geo().Add(ctx, "geo:shops", 9.9937, 53.5511, "hamburg"); err != nil {
		log.Fatal(err)
	}
	near, err := client.Geo().Search(ctx, "geo:shops", ferricstore.GeoSearchOptions{
		FromLonLat: &ferricstore.GeoCoordinate{Longitude: 13.41, Latitude: 52.52},
		ByRadius:   &ferricstore.GeoRadius{Radius: 5, Unit: "km"},
		Asc:        true, // the nearest first
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\n", near)

	// Prints:
	// [berlin-mitte]
}

// Has this address been used? "No" is certain; "yes" is worth a look in the
// database. That spares the database most of the questions.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleBloomFilterStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	if _, err := client.Bloom().Reserve(ctx, "bloom:addresses", 0.001, 1_000_000); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Bloom().Add(ctx, "bloom:addresses", "ann@example.com"); err != nil {
		log.Fatal(err)
	}
	used, err := client.Bloom().Exists(ctx, "bloom:addresses", "new@example.com")
	if err != nil {
		log.Fatal(err)
	}
	if !used {
		fmt.Println("the address is free")
	}

	// Prints:
	// the address is free
}

// Like a Bloom filter, but an entry can be taken out again: here a session
// that was signed out.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleCuckooFilterStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	if _, err := client.Cuckoo().Reserve(ctx, "cuckoo:sessions", 100_000); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Cuckoo().Add(ctx, "cuckoo:sessions", "session-9"); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Cuckoo().Del(ctx, "cuckoo:sessions", "session-9"); err != nil {
		log.Fatal(err)
	}
	open, err := client.Cuckoo().Exists(ctx, "cuckoo:sessions", "session-9")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("still open:", open)

	// Prints:
	// still open: false
}

// How often did each address ask? A table of fixed size counts millions of
// them; it may say a little too much, and never too little.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleCountMinSketchStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	if _, err := client.CountMinSketch().InitByProb(ctx, "cms:requests", 0.001, 0.01); err != nil {
		log.Fatal(err)
	}
	if _, err := client.CountMinSketch().IncrBy(ctx, "cms:requests", "203.0.113.9", 40); err != nil {
		log.Fatal(err)
	}
	counts, err := client.CountMinSketch().Query(ctx, "cms:requests", "203.0.113.9")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(counts[0])

	// Prints:
	// 40
}

// The most searched words, without keeping a counter for every word.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleTopKStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	if _, err := client.TopK().Reserve(ctx, "topk:searches", 2); err != nil {
		log.Fatal(err)
	}
	_, err := client.TopK().IncrBy(ctx, "topk:searches",
		ferricstore.TopKIncrement{Item: "lamp", Count: 30},
		ferricstore.TopKIncrement{Item: "chair", Count: 12},
	)
	if err != nil {
		log.Fatal(err)
	}
	words, err := client.TopK().ListWithCount(ctx, "topk:searches")
	if err != nil {
		log.Fatal(err)
	}
	for _, word := range words {
		fmt.Printf("%s %d\n", word.Item, word.Count)
	}

	// Prints:
	// lamp 30
	// chair 12
}

// How long do most requests take? A digest answers for any share of them
// without keeping each time.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleTDigestStore() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	if _, err := client.TDigest().Create(ctx, "tdigest:latency", nil); err != nil {
		log.Fatal(err)
	}
	if _, err := client.TDigest().Add(ctx, "tdigest:latency", 12, 15, 11, 14, 480); err != nil {
		log.Fatal(err)
	}
	slowest, err := client.TDigest().Max(ctx, "tdigest:latency")
	if err != nil {
		log.Fatal(err)
	}
	median, err := client.TDigest().Quantile(ctx, "tdigest:latency", 0.5)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("half take at most %.0f ms, the slowest took %.0f ms\n", median[0], slowest)

	// Prints:
	// half take at most 14 ms, the slowest took 480 ms
}

// Only one machine may rebuild the search index. The lock names its owner and
// ends by itself if the owner dies.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleClient_Lock() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	if _, err := client.Lock(ctx, "lock:search-index", "machine-a", 60_000); err != nil {
		log.Fatal(err)
	}
	_, err := client.Lock(ctx, "lock:search-index", "machine-b", 60_000)
	if err != nil && strings.Contains(err.Error(), "held by another owner") {
		fmt.Println("machine-b: somebody else builds the index")
	}
	if _, err := client.Unlock(ctx, "lock:search-index", "machine-a"); err != nil {
		log.Fatal(err)
	}

	// Prints:
	// machine-b: somebody else builds the index
}

// Two sign-in attempts a minute for each address, counted across all servers.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleClient_RateLimitAdd() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	for attempt := 0; attempt < 3; attempt++ {
		answer, err := client.RateLimitAdd(ctx, "rate:sign-in:203.0.113.9", 60_000, 2, 1)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(answer.Status, answer.Remaining)
	}

	// Prints:
	// allowed 1
	// allowed 0
	// denied 0
}

// Money moves from one account to another, and nobody sees the moment in
// between. The keys share the part in braces, which puts them on one shard.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleClient_TransactionForKeys() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	if err := client.KV().Set(ctx, "{bank:7}:savings", "500"); err != nil {
		log.Fatal(err)
	}

	transfer, err := client.TransactionForKeys(ctx, "{bank:7}:savings", "{bank:7}:checking")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = transfer.Discard(ctx) }() // no effect after Exec
	if _, err := transfer.Command(ctx, "DECRBY", "{bank:7}:savings", 200); err != nil {
		log.Fatal(err)
	}
	if _, err := transfer.Command(ctx, "INCRBY", "{bank:7}:checking", 200); err != nil {
		log.Fatal(err)
	}
	balances, err := transfer.Exec(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(balances)

	// Prints:
	// [300 200]
}

// Every web server hears at once that a price changed. A message is not kept:
// who does not listen misses it.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExamplePubSub() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	prices, err := client.OpenPubSub()
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = prices.Close() }()
	if _, err := prices.Subscribe(ctx, "pubsub:prices"); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Publish(ctx, "pubsub:prices", "lamp=129"); err != nil {
		log.Fatal(err)
	}
	message, err := prices.Next(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s: %s\n", message.Channel, message.Payload)

	// Prints:
	// pubsub:prices: lamp=129
}
