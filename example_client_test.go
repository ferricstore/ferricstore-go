package ferricstore_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

// One client serves a whole program: it is safe to share between goroutines
// and keeps one connection, over which many requests run at the same time.
func ExampleNewClient() {
	client := ferricstore.NewClient("127.0.0.1:6388",
		ferricstore.WithCodec(ferricstore.JSONCodec{}),
		ferricstore.WithNativeOptions(
			ferricstore.WithNativeClientName("orders-api"),
			ferricstore.WithNativeTimeout(5*time.Second),
		))
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	answer, err := client.Ping(ctx) // the first command connects
	if err != nil {
		log.Fatal("FerricStore cannot be reached: ", err)
	}
	fmt.Println(answer)

	// Prints:
	// PONG
}

// The address comes from the environment, so that the same program runs on a
// laptop and in production. The scheme picks the transport: ferric, ferrics
// (TLS), http or https.
func ExampleNewClientFromURL() {
	url := os.Getenv("FERRICSTORE_URL")
	if url == "" {
		url = "ferric://127.0.0.1:6388"
	}
	client, err := ferricstore.NewClientFromURL(url)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = client.Close() }()
}

// A function in the cloud often may not open a TCP connection of its own. It
// sends the same commands over HTTPS.
func ExampleWithHTTPOptions() {
	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
		ferricstore.WithHTTPOptions(
			ferricstore.WithHTTPBasicAuth("orders-api", os.Getenv("FERRICSTORE_PASSWORD")),
			ferricstore.WithHTTPTimeout(10*time.Second),
		))
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	_, err = ferricstore.NewQueueClient(client).Queue("email").
		Enqueue(context.Background(), "receipt-1042", "ann@example.com", ferricstore.CreateOptions{})
	if err != nil {
		log.Fatal(err)
	}
}

// Pub/Sub, transactions and push delivery need a connection that stays open.
// Over HTTP the client refuses them before it sends anything.
func ExampleErrHTTPConnectionAffineCommand() {
	client, err := ferricstore.NewClientFromURL("http://127.0.0.1:8080")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	_, err = client.Subscribe(context.Background(), "prices")
	if errors.Is(err, ferricstore.ErrHTTPConnectionAffineCommand) {
		fmt.Println("use a ferric:// address for this command")
	}

	// Output:
	// use a ferric:// address for this command
}

// A server whose certificate comes from the company's own authority needs that
// authority's certificate on the client.
func ExampleWithNativeTLS() {
	authority, err := os.ReadFile("/etc/ferricstore/ca.pem")
	if err != nil {
		log.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(authority) {
		log.Fatal("ca.pem holds no certificate")
	}
	client := ferricstore.NewClient("flows.example.com:6389", ferricstore.WithNativeOptions(
		ferricstore.WithNativeTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}),
		ferricstore.WithNativeCredentials("orders-api", os.Getenv("FERRICSTORE_PASSWORD")),
	))
	defer func() { _ = client.Close() }()
}

// A cluster splits its keys among several machines. The client learns which
// one holds what, and follows when a machine takes over from another.
func ExampleNewTopologyClientFromURLs() {
	client, err := ferricstore.NewTopologyClientFromURLs(
		[]string{"ferrics://node-a.example.com:6389", "ferrics://node-b.example.com:6389"},
		// The cluster may name machines that are not in the list above.
		ferricstore.WithTopologyTrustedHosts("node-c.example.com"),
		ferricstore.WithTopologyNativeOptions(
			ferricstore.WithNativeCredentials("orders-api", os.Getenv("FERRICSTORE_PASSWORD")),
		),
		ferricstore.WithTopologyClientOptions(ferricstore.WithCodec(ferricstore.JSONCodec{})),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = client.Close() }()
}

// Many goroutines each write one small thing. The client collects what arrives
// within a millisecond and sends it as one batch.
func ExampleNewAutoBatchClient() {
	client := ferricstore.NewAutoBatchClient("127.0.0.1:6388", ferricstore.AutoBatchOptions{
		MaxSize:       100,
		FlushInterval: time.Millisecond,
	})
	defer func() { _ = client.Close() }()

	if err := client.KV().Set(context.Background(), "sensor:7", "21.5"); err != nil {
		log.Fatal(err)
	}
}

// Several commands go to the server in one round trip. The answers come back
// in the same order.
//
// Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
func ExampleClient_Pipeline() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	answers, err := client.Pipeline(ctx, [][]any{
		{"SET", "page:home:title", "Welcome"},
		{"INCRBY", "page:home:views", 3},
		{"STRLEN", "page:home:title"},
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(answers[1], answers[2])

	// Prints:
	// 3 7
}

// JSONCodec turns maps and structs into JSON on their way to the server, and
// JSON into maps, lists, strings and float64 numbers on the way back.
func ExampleJSONCodec() {
	codec := ferricstore.JSONCodec{}
	stored, err := codec.Encode(map[string]any{"to": "ann@example.com", "total": 129})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\n", stored)

	value, err := codec.Decode(stored)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%T\n", value.(map[string]any)["total"])

	// Output:
	// {"to":"ann@example.com","total":129}
	// float64
}
