package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/marben/irpc"
)

// ErrNoAnswer means a call did not return in time after its ctx was done: the stream is stuck.
var ErrNoAnswer = errors.New("no answer after the ctx was done")

// EarlyExit reads the first 3 numbers of Count and leaves the range, calls times on the same connection.
//
// A returned channel is fed by a goroutine, like any channel produced by a goroutine: whoever stops
// reading early must cancel the ctx of the call. Each call gets its own ctx and cancels it on return,
// so its session ends. Without the cancel every call would leave its session open on the server,
// and after DefaultMaxStreamSessions (64) calls every stream call on the connection would fail
// with ErrStreamTooManySessions.
func EarlyExit(ctx context.Context, c *Conn, calls int) error {
	firstThree := func() ([]int, error) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel() // ends the session when we stop reading

		numbers, err := c.Client.Count(ctx, 1000)
		if err != nil {
			return nil, err
		}

		var first []int
		for v := range numbers {
			first = append(first, v)
			if len(first) == 3 {
				break
			}
		}

		return first, nil
	}

	for i := 1; i <= calls; i++ {
		first, err := firstThree()
		if err != nil {
			return fmt.Errorf("call %d: %w", i, err)
		}

		if len(first) != 3 {
			return fmt.Errorf("call %d: got %v", i, first)
		}
	}

	return nil
}

// BrokenReturnedChannel reads Count and drops the connection after 3 numbers.
// The channel is closed, as it would be if the server had finished: the ctx prepared with
// irpc.WithStreamCancel tells the two cases apart, context.Cause after the range is the error
// that broke the stream. It returns how many numbers it read and that error.
func BrokenReturnedChannel(ctx context.Context, c *Conn) (received int, cause error, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	ctx = irpc.WithStreamCancel(ctx, cancel)

	numbers, err := c.Client.Count(ctx, 100)
	if err != nil {
		return 0, nil, err
	}

	for range numbers {
		received++
		if received == 3 {
			c.Raw.Close() // simulates a network failure
		}
	}

	return received, context.Cause(ctx), nil
}

// BrokenChannelParameter streams numbers to Sum and gives up after giveUp.
// The session ends, irpc closes the channel on the server, the plain range of Sum ends,
// Sum sees ctx done and answers: the call returns the ctx error.
//
// irpc sends the cancellation to the server and waits for its response: if the server stayed
// blocked in its range, Sum would never return. It waits at most wait after giving up,
// then returns ErrNoAnswer.
func BrokenChannelParameter(ctx context.Context, c *Conn, giveUp, wait time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, giveUp)
	defer cancel()

	numbers := make(chan int)

	go func() {
		defer close(numbers)

		for i := 0; ; i++ {
			select {
			case numbers <- i:
			case <-ctx.Done():
				return
			}

			time.Sleep(countEvery)
		}
	}()

	errC := make(chan error, 1)
	go func() { errC <- c.Client.Sum(ctx, numbers) }()

	select {
	case err := <-errC:
		return err
	case <-time.After(giveUp + wait):
		return ErrNoAnswer
	}
}
