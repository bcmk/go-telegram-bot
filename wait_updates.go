package bot

import (
	"context"
	"sync"
)

// waitUpdates listen Updates channel and run the handler
func (b *Bot) waitUpdates(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case <-b.draining:
			return
		case upd := <-b.updates:
			b.process(ctx, upd, true)
		}
	}
}

// drainUpdates dispatches updates still buffered in the channel through the
// handlers, so Shutdown does not drop them. ctx is the context passed to
// Shutdown, so handlers run under the caller's shutdown deadline.
func (b *Bot) drainUpdates(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			if n := len(b.updates); n > 0 {
				b.error("shutdown deadline reached, %d updates undrained", n)
			}
			return
		case upd := <-b.updates:
			b.process(ctx, upd, true)
		default:
			return
		}
	}
}
