package lifecycle

import (
	"context"
	"sync/atomic"
	"time"
)

// countEvery paces Count, so a caller can drop the connection in the middle of the stream.
const countEvery = 10 * time.Millisecond

// Impl implements StreamLifecycleService the way a Go programmer naturally writes it.
// It counts its open streams, so a leaked one can be seen.
type Impl struct {
	// Logf, if set, receives what the implementation does.
	Logf func(format string, args ...any)

	countOpen atomic.Int64
	sumOpen   atomic.Int64
}

// Open returns how many Count and Sum streams are open now.
func (s *Impl) Open() (count, sum int64) {
	return s.countOpen.Load(), s.sumOpen.Load()
}

func (s *Impl) logf(format string, args ...any) {
	if s.Logf != nil {
		s.Logf(format, args...)
	}
}

// Count produces n numbers in its own goroutine. It stops when ctx is done.
func (s *Impl) Count(ctx context.Context, n int) (<-chan int, error) {
	s.logf("server: Count opened (open now: %d)", s.countOpen.Add(1))

	out := make(chan int)

	go func() {
		defer close(out)
		defer func() { s.logf("server: Count closed (open now: %d)", s.countOpen.Add(-1)) }()

		for i := range n {
			select {
			case out <- i:
			case <-ctx.Done():
				return
			}

			time.Sleep(countEvery)
		}
	}()

	return out, nil
}

// Sum reads with a plain range: the channel is closed when the caller closes its own,
// or when the stream is interrupted. ctx.Err() after the range tells the two apart.
func (s *Impl) Sum(ctx context.Context, numbers <-chan int) error {
	s.logf("server: Sum opened (open now: %d)", s.sumOpen.Add(1))
	defer func() { s.logf("server: Sum closed (open now: %d)", s.sumOpen.Add(-1)) }()

	sum := 0
	for v := range numbers {
		sum += v
	}

	if err := ctx.Err(); err != nil {
		s.logf("server: Sum interrupted, partial sum = %d: %v", sum, context.Cause(ctx))
		return err
	}

	s.logf("server: Sum = %d", sum)

	return nil
}
