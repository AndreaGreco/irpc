# IRPC streaming: stream lifecycle

How the caller and the implementation of a stream handle a stream that does not end normally.
For how channel streams work, start from [../basic](../basic).

`lifecycle.go` declares `StreamLifecycleService`, with one stream in each direction:

```go
type StreamLifecycleService interface {
	Count(ctx context.Context, n int) (<-chan int, error) // server -> client
	Sum(ctx context.Context, numbers <-chan int) error     // client -> server
}
```

`impl.go` implements it the way a Go programmer naturally writes it (a producing goroutine, a plain `range`),
and counts its open streams.

## The demos

| Demo | What happens | What the code does |
|---|---|---|
| `EarlyExit` | the caller reads 3 numbers from `Count` and leaves the range, 70 times on one connection | cancels the ctx of each call on return, so its session ends |
| `BrokenReturnedChannel` | the connection drops while the caller reads `Count` | prepares ctx with `irpc.WithStreamCancel`, checks `context.Cause(ctx)` after the range |
| `BrokenChannelParameter` | the caller gives up after 1s while sending to `Sum` | `Sum` checks `ctx.Err()` after its range |

- **Leaving early.** A returned channel is fed by a goroutine, like any channel produced by a goroutine:
  whoever stops reading early cancels the ctx of the call. Without the cancel every call leaves its session open
  on the server, and after `irpc.DefaultMaxStreamSessions` (64) of them every stream call on the connection fails
  with `irpcgen.ErrStreamTooManySessions`.
- **A broken returned channel** is closed like a complete one. The caller creates its ctx with `context.WithCancelCause`
  and hands the cancel to irpc with `irpc.WithStreamCancel`: the generated client calls it with the error before closing
  the channel, so after the range `context.Cause(ctx)` is nil for a complete stream, and the error for a broken one.
- **A broken channel parameter** is closed on the server when the session ends, so the plain `range` of the implementation
  always ends. The implementation checks `ctx.Err()` after reading, and returns: the caller, which waits for the response
  after cancelling, returns too.

## Transports

The demos run over two media, with the server and the client in the same process:

- `tcp`: a loopback TCP connection, buffered by the kernel;
- `pipe`: `net.Pipe`, in memory and unbuffered: every write waits for the other side to read it.

## Running

```bash
go generate ./lifecycle.go                              # regenerates lifecycle_irpc.go
go test -race .                                         # every demo on every transport, with goleak
go run ./cmd/demo                                       # every demo on every transport, with the server logs
go run ./cmd/demo -transport pipe -demo broken-stream   # one of them
```

```
=== broken-stream over tcp (goroutines: 3)
server: Count opened (open now: 1)
returned channel: connection dropped after 3 numbers, range ended after 3, interrupted by: irpc: endpoint closed by peer
server: Sum opened (open now: 1)
server: Count closed (open now: 0)
server: Sum interrupted, partial sum = 4560: context deadline exceeded
server: Sum closed (open now: 0)
channel parameter: gave up after 1s, Sum => context canceled
=== broken-stream over tcp done: Count open = 0, Sum open = 0, goroutines: 3
```
