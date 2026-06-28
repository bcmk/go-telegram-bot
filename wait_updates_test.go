package bot

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-telegram/bot/models"
)

// TestDrainUpdates checks drainUpdates dispatches every buffered update under
// the live context it is given.
func TestDrainUpdates(t *testing.T) {
	var processed int32
	b := &Bot{
		notAsyncHandlers: true,
		defaultHandlerFunc: func(ctx context.Context, _ *Bot, _ *models.Update) {
			if ctx.Err() != nil {
				t.Errorf("handler ran under a cancelled context: %v", ctx.Err())
			}
			atomic.AddInt32(&processed, 1)
		},
		updates: make(chan *models.Update, 10),
	}

	const buffered = 5
	for i := 0; i < buffered; i++ {
		b.updates <- &models.Update{ID: int64(i)}
	}

	b.drainUpdates(context.Background())

	if got := atomic.LoadInt32(&processed); got != buffered {
		t.Errorf("processed = %d, want %d", got, buffered)
	}
}

// TestDrainUpdatesAsync checks the default async path drains the whole channel.
func TestDrainUpdatesAsync(t *testing.T) {
	const buffered = 5
	var wg sync.WaitGroup
	wg.Add(buffered)
	b := &Bot{
		defaultHandlerFunc: func(context.Context, *Bot, *models.Update) {
			wg.Done()
		},
		updates: make(chan *models.Update, 10),
	}

	for i := 0; i < buffered; i++ {
		b.updates <- &models.Update{ID: int64(i)}
	}

	b.drainUpdates(context.Background())

	if n := len(b.updates); n != 0 {
		t.Errorf("channel not drained: %d updates left", n)
	}
	wg.Wait()
}

// TestShutdown checks Shutdown drains the buffer through the worker and returns
// once the worker has exited.
func TestShutdown(t *testing.T) {
	var processed int32
	b := &Bot{
		notAsyncHandlers: true,
		draining:         make(chan struct{}),
		defaultHandlerFunc: func(context.Context, *Bot, *models.Update) {
			atomic.AddInt32(&processed, 1)
		},
		updates: make(chan *models.Update, 10),
	}

	const buffered = 5
	for i := 0; i < buffered; i++ {
		b.updates <- &models.Update{ID: int64(i)}
	}

	b.runnersWG.Add(1)
	go b.waitUpdates(context.Background(), &b.runnersWG)

	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown returned error: %v", err)
	}
	if got := atomic.LoadInt32(&processed); got != buffered {
		t.Errorf("processed = %d, want %d", got, buffered)
	}
}

// TestShutdownWaitsForAsyncHandlers checks Shutdown does not return until the
// async handlers it dispatched have finished.
func TestShutdownWaitsForAsyncHandlers(t *testing.T) {
	const buffered = 5
	var finished int32
	started := make(chan struct{}, buffered)
	release := make(chan struct{})
	b := &Bot{
		draining: make(chan struct{}),
		defaultHandlerFunc: func(context.Context, *Bot, *models.Update) {
			started <- struct{}{}
			<-release
			atomic.AddInt32(&finished, 1)
		},
		updates: make(chan *models.Update, 10),
	}

	for i := 0; i < buffered; i++ {
		b.updates <- &models.Update{ID: int64(i)}
	}

	shutdownReturned := make(chan struct{})
	go func() {
		_ = b.Shutdown(context.Background())
		close(shutdownReturned)
	}()

	for i := 0; i < buffered; i++ {
		<-started
	}
	select {
	case <-shutdownReturned:
		t.Fatal("Shutdown returned before async handlers finished")
	default:
	}

	close(release)
	<-shutdownReturned

	if got := atomic.LoadInt32(&finished); got != buffered {
		t.Errorf("finished = %d, want %d", got, buffered)
	}
}

// TestShutdownDrainsAfterRunnersExit checks Shutdown waits for runners to exit
// before draining, so a producer's final push is not lost. The fake runner
// pushes one update on the drain signal, like getUpdates flushing a last batch.
func TestShutdownDrainsAfterRunnersExit(t *testing.T) {
	var processed int32
	b := &Bot{
		notAsyncHandlers: true,
		draining:         make(chan struct{}),
		defaultHandlerFunc: func(context.Context, *Bot, *models.Update) {
			atomic.AddInt32(&processed, 1)
		},
		updates: make(chan *models.Update, 10),
	}

	b.runnersWG.Add(1)
	go func() {
		defer b.runnersWG.Done()
		<-b.draining
		b.updates <- &models.Update{ID: 99}
	}()

	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := atomic.LoadInt32(&processed); got != 1 {
		t.Errorf("processed = %d, want 1 (final pushed update must be drained)", got)
	}
}

// TestShutdownBarrierWaitsForInflightWebhook checks that an update enqueued by
// a webhook handler that already passed the draining gate is still drained:
// Shutdown's barrier waits for the handler to release before draining, so the
// enqueue cannot land after the drain emptied the channel.
func TestShutdownBarrierWaitsForInflightWebhook(t *testing.T) {
	var processed int32
	b := &Bot{
		notAsyncHandlers: true,
		draining:         make(chan struct{}),
		defaultHandlerFunc: func(context.Context, *Bot, *models.Update) {
			atomic.AddInt32(&processed, 1)
		},
		updates: make(chan *models.Update, 10),
	}

	// Stand in for a handler that passed the gate and holds the enqueue lock.
	b.webhookMx.RLock()

	shutdownReturned := make(chan struct{})
	go func() {
		_ = b.Shutdown(context.Background())
		close(shutdownReturned)
	}()

	// The barrier must block the drain while the lock is held.
	select {
	case <-shutdownReturned:
		t.Fatal("Shutdown returned before the in-flight webhook released")
	case <-time.After(50 * time.Millisecond):
	}

	// The handler enqueues, then releases; the barrier proceeds and drains it.
	b.updates <- &models.Update{ID: 1}
	b.webhookMx.RUnlock()

	<-shutdownReturned
	if got := atomic.LoadInt32(&processed); got != 1 {
		t.Errorf("processed = %d, want 1 (in-flight enqueue must be drained)", got)
	}
}

// TestShutdownConcurrent checks concurrent Shutdown calls are serialized and do
// not race on the handler WaitGroup (meaningful under -race).
func TestShutdownConcurrent(t *testing.T) {
	b := &Bot{
		draining:           make(chan struct{}),
		defaultHandlerFunc: func(context.Context, *Bot, *models.Update) {},
		updates:            make(chan *models.Update, 10),
	}
	for i := 0; i < 5; i++ {
		b.updates <- &models.Update{ID: int64(i)}
	}

	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = b.Shutdown(context.Background())
		}()
	}
	wg.Wait()
}
