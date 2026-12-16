package event

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics instruments event delivery failure and dead-letter paths.
type Metrics struct {
	HandlerFailures *prometheus.CounterVec
	DeadLetters     *prometheus.CounterVec
	RelayFailures   prometheus.Counter
}

// NewMetrics registers data-plane delivery metrics.
func NewMetrics(registerer prometheus.Registerer) *Metrics {
	factory := promauto.With(registerer)
	return &Metrics{
		HandlerFailures: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "axis_event_handler_failures_total",
			Help: "Number of failed event handler attempts.",
		}, []string{"pipeline", "topic"}),
		DeadLetters: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "axis_event_dead_letters_total",
			Help: "Number of event messages moved to dead letter topics.",
		}, []string{"pipeline", "topic", "dead_letter_topic"}),
		RelayFailures: factory.NewCounter(prometheus.CounterOpts{
			Name: "axis_event_relay_failures_total",
			Help: "Number of failed outbox relay polling cycles.",
		}),
	}
}
