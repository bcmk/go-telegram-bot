package bot

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/go-telegram/bot/models"
)

func (b *Bot) WebhookHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if b.webhookSecretToken != "" && req.Header.Get("X-Telegram-Bot-Api-Secret-Token") != b.webhookSecretToken {
			b.error("invalid webhook secret token received from update")
			return
		}

		body, errReadBody := io.ReadAll(req.Body)
		if errReadBody != nil {
			b.error("error read request body, %w", errReadBody)
			return
		}

		update := &models.Update{}

		errDecode := json.Unmarshal(body, update)
		if errDecode != nil {
			b.error("error decode request body, %s, %w", body, errDecode)
			return
		}

		if b.isDebug {
			b.debugHandler("webhook request '%s'", body)
		}

		// Read-hold across the gate check and the enqueue, so Shutdown's
		// barrier (a write-acquire) cannot let the drain run between them.
		b.webhookMx.RLock()
		defer b.webhookMx.RUnlock()

		select {
		case <-req.Context().Done():
			b.error("some updates lost, ctx done")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case <-b.draining:
			// Shutting down: reject so Telegram redelivers, a backstop for
			// requests still arriving if the server/webhook was not stopped.
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		default:
		}

		select {
		case b.updates <- update:
		case <-b.draining:
			w.WriteHeader(http.StatusServiceUnavailable)
		case <-req.Context().Done():
			b.error("failed to send update, ctx done")
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}
}
