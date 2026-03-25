// Package alerting implements the price alert engine that evaluates user-defined
// alerts against incoming normalized ticker data and dispatches notifications.
package alerting

import (
	"context"
	"log/slog"
	"sync"

	"github.com/skynazar/realtime-market-data-platform/internal/model"
)

// Notifier dispatches alert notifications to users.
type Notifier interface {
	Send(ctx context.Context, alert model.Alert, ticker model.Ticker) error
}

// AlertStore persists and retrieves user alerts.
type AlertStore interface {
	GetActiveAlerts(ctx context.Context, symbol string) ([]model.Alert, error)
	MarkTriggered(ctx context.Context, alertID string) error
}

// Engine evaluates price alerts against live ticker data.
type Engine struct {
	store    AlertStore
	notifier Notifier
	logger   *slog.Logger

	mu    sync.RWMutex
	cache map[string][]model.Alert // symbol -> active alerts (in-memory cache)
}

// New creates a new alert engine.
func New(store AlertStore, notifier Notifier, logger *slog.Logger) *Engine {
	return &Engine{
		store:    store,
		notifier: notifier,
		logger:   logger,
		cache:    make(map[string][]model.Alert),
	}
}

// Process evaluates all active alerts for the given ticker.
func (e *Engine) Process(ctx context.Context, tick model.Ticker) error {
	alerts, err := e.getAlerts(ctx, tick.Symbol)
	if err != nil {
		return err
	}

	for _, alert := range alerts {
		if alert.Triggered {
			continue
		}

		if e.shouldTrigger(alert, tick) {
			e.logger.Info("alert triggered",
				"alert_id", alert.ID,
				"user_id", alert.UserID,
				"symbol", tick.Symbol,
				"type", alert.Type,
				"threshold", alert.Threshold,
				"price", tick.Price,
			)

			if err := e.store.MarkTriggered(ctx, alert.ID); err != nil {
				e.logger.Error("mark triggered failed", "alert_id", alert.ID, "error", err)
			}

			if err := e.notifier.Send(ctx, alert, tick); err != nil {
				e.logger.Error("notification failed", "alert_id", alert.ID, "error", err)
			}

			// Invalidate cache for this symbol
			e.mu.Lock()
			delete(e.cache, tick.Symbol)
			e.mu.Unlock()
		}
	}

	return nil
}

func (e *Engine) getAlerts(ctx context.Context, symbol string) ([]model.Alert, error) {
	e.mu.RLock()
	cached, ok := e.cache[symbol]
	e.mu.RUnlock()

	if ok {
		return cached, nil
	}

	alerts, err := e.store.GetActiveAlerts(ctx, symbol)
	if err != nil {
		return nil, err
	}

	e.mu.Lock()
	e.cache[symbol] = alerts
	e.mu.Unlock()

	return alerts, nil
}

func (e *Engine) shouldTrigger(alert model.Alert, tick model.Ticker) bool {
	switch alert.Type {
	case model.AlertTypePrice, model.AlertTypeStopLoss, model.AlertTypeTakeProfit:
		return e.checkPriceThreshold(alert, tick.Price)
	case model.AlertTypeChangePct:
		return e.checkPriceThreshold(alert, tick.ChangePct)
	default:
		return false
	}
}

func (e *Engine) checkPriceThreshold(alert model.Alert, value float64) bool {
	switch alert.Direction {
	case model.DirectionAbove:
		return value >= alert.Threshold
	case model.DirectionBelow:
		return value <= alert.Threshold
	default:
		return false
	}
}
