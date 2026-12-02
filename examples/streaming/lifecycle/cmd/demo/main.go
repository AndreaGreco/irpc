// Command demo runs the stream lifecycle demos, with the server and the client in the same process.
//
//	go run ./cmd/demo                                # every demo, on every transport
//	go run ./cmd/demo -transport pipe -demo broken-stream
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"time"

	"github.com/marben/irpc/examples/streaming/lifecycle"
)

var demos = []string{"early-exit", "broken-stream"}

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	transport := flag.String("transport", "", "tcp or pipe (default: both)")
	demo := flag.String("demo", "", "early-exit or broken-stream (default: both)")
	flag.Parse()

	transports := lifecycle.Transports
	if *transport != "" {
		transports = []string{*transport}
	}

	selected := demos
	if *demo != "" {
		if !slices.Contains(demos, *demo) {
			log.Fatalf("unknown demo %q, use one of %v", *demo, demos)
		}

		selected = []string{*demo}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	for _, t := range transports {
		for _, d := range selected {
			run(ctx, t, d)
		}
	}
}

func run(ctx context.Context, transport, demo string) {
	log.Printf("=== %s over %s (goroutines: %d)", demo, transport, runtime.NumGoroutine())

	impl := &lifecycle.Impl{Logf: log.Printf}

	connect := func() *lifecycle.Conn {
		c, err := lifecycle.Connect(transport, impl)
		if err != nil {
			log.Fatalf("connect: %v", err)
		}

		return c
	}

	switch demo {
	case "early-exit":
		quiet := &lifecycle.Impl{} // 70 calls: don't log every open and close
		c, err := lifecycle.Connect(transport, quiet)
		if err != nil {
			log.Fatalf("connect: %v", err)
		}

		const calls = 70

		if err := lifecycle.EarlyExit(ctx, c, calls); err != nil {
			log.Printf("early exit: %v", err)
		} else {
			log.Printf("early exit: %d calls left the range after 3 numbers, every session closed", calls)
		}

		c.Close()
		impl = quiet

	case "broken-stream":
		c := connect()

		received, cause, err := lifecycle.BrokenReturnedChannel(ctx, c)
		switch {
		case err != nil:
			log.Printf("returned channel: %v", err)
		case cause != nil:
			log.Printf("returned channel: connection dropped after 3 numbers, range ended after %d, interrupted by: %v",
				received, cause)
		default:
			log.Printf("returned channel: range ended after %d numbers, and the stream looks complete", received)
		}

		c.Close()

		c = connect()

		err = lifecycle.BrokenChannelParameter(ctx, c, time.Second, 3*time.Second)
		log.Printf("channel parameter: gave up after 1s, Sum => %v", err)

		c.Close()
	}

	// the implementation's goroutines end after the connection is closed: give them a moment
	time.Sleep(100 * time.Millisecond)

	count, sum := impl.Open()
	log.Printf("=== %s over %s done: Count open = %d, Sum open = %d, goroutines: %d",
		demo, transport, count, sum, runtime.NumGoroutine())
}
