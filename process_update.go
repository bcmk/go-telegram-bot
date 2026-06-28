package bot

import (
	"context"

	"github.com/go-telegram/bot/models"
)

func applyMiddlewares(h HandlerFunc, m ...Middleware) HandlerFunc {
	if len(m) < 1 {
		return h
	}
	wrapped := h
	for i := len(m) - 1; i >= 0; i-- {
		wrapped = m[i](wrapped)
	}
	return wrapped
}

// ProcessUpdate allows you to process update
func (b *Bot) ProcessUpdate(ctx context.Context, upd *models.Update) {
	b.process(ctx, upd, false)
}

// process runs the update's handler. When track is set, an async handler is
// registered with handlersWG so Shutdown can wait for it. The exported
// ProcessUpdate does not track, to keep its Add from racing Shutdown's Wait.
func (b *Bot) process(ctx context.Context, upd *models.Update, track bool) {
	h := b.findHandler(upd)

	r := applyMiddlewares(h, b.middlewares...)

	if b.notAsyncHandlers {
		r(ctx, b, upd)
		return
	}

	if !track {
		go r(ctx, b, upd)
		return
	}

	b.handlersWG.Add(1)
	go func() {
		defer b.handlersWG.Done()
		r(ctx, b, upd)
	}()
}

func (b *Bot) findHandler(upd *models.Update) HandlerFunc {
	b.handlersMx.RLock()
	defer b.handlersMx.RUnlock()

	for _, h := range b.handlers {
		if h.match(upd) {
			return h.handler
		}
	}

	return b.defaultHandlerFunc
}
