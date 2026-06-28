package bot

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-telegram/bot/models"
)

const (
	defaultPollTimeout      = time.Minute
	defaultUpdatesChanCap   = 1024
	defaultCheckInitTimeout = time.Second * 5
	defaultWorkers          = 1
)

type HttpClient interface {
	Do(*http.Request) (*http.Response, error)
}

type ErrorsHandler func(err error)
type DebugHandler func(format string, args ...any)
type Middleware func(next HandlerFunc) HandlerFunc
type HandlerFunc func(ctx context.Context, bot *Bot, update *models.Update)
type MatchFunc func(update *models.Update) bool

// Bot represents Telegram Bot main object
type Bot struct {
	lastUpdateID int64

	url                string
	token              string
	pollTimeout        time.Duration
	skipGetMe          bool
	webhookSecretToken string
	testEnvironment    bool
	workers            int
	notAsyncHandlers   bool

	defaultHandlerFunc HandlerFunc

	errorsHandler ErrorsHandler
	debugHandler  DebugHandler

	middlewares []Middleware

	handlersMx sync.RWMutex
	handlers   []handler

	client           HttpClient
	isDebug          bool
	checkInitTimeout time.Duration

	allowedUpdates AllowedUpdates

	updates chan *models.Update

	draining   chan struct{}
	drainOnce  sync.Once
	shutdownMx sync.Mutex
	runnersWG  sync.WaitGroup
	handlersWG sync.WaitGroup
	// webhookMx guards the gate-check-and-enqueue in WebhookHandler.
	// Handlers read-hold it; Shutdown write-acquires it as a barrier before
	// draining, so no enqueue that passed the gate lands after the drain.
	webhookMx sync.RWMutex
}

// New creates new Bot instance
func New(token string, options ...Option) (*Bot, error) {
	if strings.TrimSpace(token) == "" {
		return nil, fmt.Errorf("empty token")
	}

	b := &Bot{
		url:         "https://api.telegram.org",
		token:       token,
		pollTimeout: defaultPollTimeout,
		client: &http.Client{
			Timeout: defaultPollTimeout,
		},
		defaultHandlerFunc: defaultHandler,
		errorsHandler:      defaultErrorsHandler,
		debugHandler:       defaultDebugHandler,
		checkInitTimeout:   defaultCheckInitTimeout,
		workers:            defaultWorkers,

		updates:  make(chan *models.Update, defaultUpdatesChanCap),
		draining: make(chan struct{}),
	}

	for _, o := range options {
		o(b)
	}

	ctx, cancel := context.WithTimeout(context.Background(), b.checkInitTimeout)
	defer cancel()

	if !b.skipGetMe {
		_, err := b.GetMe(ctx)
		if err != nil {
			return nil, fmt.Errorf("error call getMe, %w", err)
		}
	}

	return b, nil
}

// ID returns the bot user id from the token prefix ("<id>:<secret>").
func (b *Bot) ID() int64 {
	i, _ := strconv.ParseInt(strings.Split(b.token, ":")[0], 10, 64)
	return i
}

// SetToken sets the bot token
func (b *Bot) SetToken(token string) {
	b.token = token
}

// Token returns the bot token
func (b *Bot) Token() string {
	return b.token
}

// StartWebhook starts the Bot with webhook mode
func (b *Bot) StartWebhook(ctx context.Context) {
	b.runnersWG.Add(b.workers)
	for i := 0; i < b.workers; i++ {
		go b.waitUpdates(ctx, &b.runnersWG)
	}

	b.runnersWG.Wait()
}

// Start the bot
func (b *Bot) Start(ctx context.Context) {
	b.runnersWG.Add(1 + b.workers)

	go b.getUpdates(ctx, &b.runnersWG)
	for i := 0; i < b.workers; i++ {
		go b.waitUpdates(ctx, &b.runnersWG)
	}

	b.runnersWG.Wait()
}

// Shutdown gracefully stops the bot: it signals the workers and getUpdates to
// stop, waits for them to exit, drains everything still buffered through the
// handlers, and waits for those handlers (including async ones) to finish. Each
// phase is bounded by ctx. The run context is never touched, so Shutdown works
// whether or not it has been cancelled. Once it begins, WebhookHandler rejects
// new webhooks with 503 so Telegram redelivers them. Safe to call repeatedly or
// concurrently; a concurrent call blocks until the in-progress one returns (its
// own ctx does not interrupt that wait), then no-ops.
func (b *Bot) Shutdown(ctx context.Context) error {
	b.shutdownMx.Lock()
	defer b.shutdownMx.Unlock()

	b.drainOnce.Do(func() { close(b.draining) })

	if err := waitWG(ctx, &b.runnersWG); err != nil {
		return err
	}

	// Barrier: wait out any webhook enqueue that already passed the draining
	// gate, so drainUpdates cannot empty the channel while one is in flight.
	// The guarded section holds no I/O, so this returns promptly.
	if err := b.barrierWebhooks(ctx); err != nil {
		return err
	}

	b.drainUpdates(ctx)

	return waitWG(ctx, &b.handlersWG)
}

// barrierWebhooks blocks until no webhook handler holds the enqueue lock,
// i.e. every enqueue that passed the draining gate has landed. Bounded by ctx.
func (b *Bot) barrierWebhooks(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		b.webhookMx.Lock()
		b.webhookMx.Unlock() //nolint:staticcheck // barrier: acquire then release
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// waitWG waits for wg, bounded by ctx.
func waitWG(ctx context.Context, wg *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func defaultErrorsHandler(err error) {
	log.Printf("[TGBOT] [ERROR] %v", err)
}

func defaultDebugHandler(format string, args ...any) {
	log.Printf("[TGBOT] [DEBUG] "+format, args...)
}

func defaultHandler(_ context.Context, _ *Bot, update *models.Update) {
	log.Printf("[TGBOT] [UPDATE] %+v", update)
}

func (b *Bot) error(format string, args ...any) {
	b.errorsHandler(fmt.Errorf(format, args...))
}

// True and False returns the pointer to bool
func True() *bool {
	b := true
	return &b
}

// False and True returns the pointer to bool
func False() *bool {
	b := false
	return &b
}

// FileDownloadLink returns the file download link
func (b *Bot) FileDownloadLink(f *models.File) string {
	return fmt.Sprintf("%s/file/bot%s/%s", b.url, b.token, f.FilePath)
}
