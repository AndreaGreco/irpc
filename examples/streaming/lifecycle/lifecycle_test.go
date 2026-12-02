package lifecycle

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// eachTransport runs test on every transport, with a fresh Impl, and checks that no stream
// and no goroutine is left behind once the connections are closed.
func eachTransport(t *testing.T, test func(t *testing.T, transport string, impl *Impl)) {
	for _, transport := range Transports {
		t.Run(transport, func(t *testing.T) {
			t.Cleanup(func() { goleak.VerifyNone(t) }) // registered first, so it runs last

			impl := &Impl{Logf: t.Logf}

			test(t, transport, impl)

			// the implementation's goroutines see the end of their session after the call returns
			deadline := time.Now().Add(time.Second)
			for {
				count, sum := impl.Open()
				if count == 0 && sum == 0 {
					break
				}

				if time.Now().After(deadline) {
					t.Fatalf("streams left open: Count = %d, Sum = %d", count, sum)
				}

				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

func connect(t *testing.T, transport string, impl *Impl) *Conn {
	t.Helper()

	c, err := Connect(transport, impl)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(c.Close)

	return c
}

// leaving a returned channel early and cancelling ctx ends the session:
// more calls than DefaultMaxStreamSessions succeed on one connection
func TestEarlyExit(t *testing.T) {
	eachTransport(t, func(t *testing.T, transport string, impl *Impl) {
		c := connect(t, transport, impl)

		if err := EarlyExit(t.Context(), c, 70); err != nil {
			t.Fatal(err)
		}
	})
}

// the connection drops while the client reads a returned channel: the channel is closed,
// and the ctx prepared with irpc.WithStreamCancel tells the reader that the stream broke
func TestBrokenReturnedChannel(t *testing.T) {
	eachTransport(t, func(t *testing.T, transport string, impl *Impl) {
		c := connect(t, transport, impl)

		received, cause, err := BrokenReturnedChannel(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}

		if received >= 100 {
			t.Fatalf("received the whole stream (%d numbers) after dropping the connection", received)
		}

		if cause == nil {
			t.Fatal("stream broken by the connection drop looks complete")
		}

		if errors.Is(cause, context.Canceled) {
			t.Fatalf("expected the connection error, got %v", cause)
		}
	})
}

// the caller gives up while sending: the channel passed to Sum is closed, its plain range ends,
// it sees ctx done, and the caller doesn't wait forever for the response
func TestBrokenChannelParameter(t *testing.T) {
	eachTransport(t, func(t *testing.T, transport string, impl *Impl) {
		c := connect(t, transport, impl)

		err := BrokenChannelParameter(t.Context(), c, 200*time.Millisecond, 2*time.Second)
		if errors.Is(err, ErrNoAnswer) {
			t.Fatal("Sum did not return: the range on the server is blocked")
		}

		if err == nil {
			t.Fatal("interrupted stream, but Sum returned no error")
		}
	})
}
