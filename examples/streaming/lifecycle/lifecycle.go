// Package lifecycle shows how the caller and the implementation of a stream handle a stream
// that does not end normally: a caller leaving a returned channel early, a connection dropping
// while the caller reads, a caller giving up while it sends.
package lifecycle

import (
	"context"
)

//go:generate go run ../../../cmd/irpc

// StreamLifecycleService has one stream in each direction.
type StreamLifecycleService interface {
	// Count sends the numbers from 0 to n-1, one every few milliseconds.
	// The caller that stops reading early cancels ctx, which ends the session.
	Count(ctx context.Context, n int) (<-chan int, error)

	// Sum reads numbers with a plain range until the channel is closed.
	// The channel is closed also when the stream is interrupted: ctx.Err() tells the two cases apart.
	Sum(ctx context.Context, numbers <-chan int) error
}
