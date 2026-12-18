package protocolcore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Detector outcomes for one endpoint.
const (
	// DetectorResultClaim means the Detector answered claim=true.
	DetectorResultClaim = "claim"
	// DetectorResultDecline means the Detector answered claim=false, the
	// answer could not be read, or the request could not be written.
	DetectorResultDecline = "decline"
	// DetectorResultTimeout means no answer arrived within the Detector
	// timeout.
	DetectorResultTimeout = "timeout"
)

// DetectOutcome is the result of one Detector round.
type DetectOutcome struct {
	// Winner is the selected endpoint, nil when no Parser claimed the frame.
	Winner *Endpoint
	// Results records the outcome per endpoint key.
	Results map[string]string
}

// ErrDetectorRoundCancelled is returned when the context ends before the
// round completed.
var ErrDetectorRoundCancelled = errors.New("detector round cancelled")

// resultRouter demultiplexes detectResult messages arriving on one
// registration connection to the rounds waiting for them, by request id.
// Several device connections may be in their Detector round at the same
// time, so every Parser's registration connection carries interleaved
// requests and answers.
type resultRouter struct {
	mu      sync.Mutex
	pending map[string]chan *DetectResultMessage
	closed  bool
}

func newResultRouter() *resultRouter {
	return &resultRouter{pending: make(map[string]chan *DetectResultMessage)}
}

// wait registers interest in id and returns the channel the answer arrives
// on. The channel is buffered so the reader never blocks on a round that has
// already timed out.
func (router *resultRouter) wait(id string) (chan *DetectResultMessage, error) {
	router.mu.Lock()
	defer router.mu.Unlock()
	if router.closed {
		return nil, errors.New("registration connection closed")
	}
	channel := make(chan *DetectResultMessage, 1)
	router.pending[id] = channel
	return channel, nil
}

// cancel drops interest in id after a timeout.
func (router *resultRouter) cancel(id string) {
	router.mu.Lock()
	delete(router.pending, id)
	router.mu.Unlock()
}

// deliver routes one answer. An answer nobody waits for is dropped: the
// round that asked has already timed out and treated the Parser as not
// claiming.
func (router *resultRouter) deliver(message *DetectResultMessage) {
	router.mu.Lock()
	defer router.mu.Unlock()
	if channel, ok := router.pending[message.ID]; ok {
		delete(router.pending, message.ID)
		channel <- message
	}
}

// close unblocks every pending round. Pending channels are closed so the
// waiting rounds see a nil message and record a decline; the registration
// handler removes the endpoint from the registry.
func (router *resultRouter) close() {
	router.mu.Lock()
	defer router.mu.Unlock()
	router.closed = true
	for id, channel := range router.pending {
		delete(router.pending, id)
		close(channel)
	}
}

// runDetectRound sends the detect request to every endpoint, then waits for
// the answers until the timeout. Writes are serial and happen first so that
// every Detector gets the same deadline; a slow write to one Parser cannot
// shorten the window of the others by more than the write itself.
//
// The endpoints slice must already be in selection order (see
// Registry.Endpoints): among the claiming endpoints, the first one wins.
func runDetectRound(
	ctx context.Context,
	endpoints []*Endpoint,
	message *DetectMessage,
	timeout time.Duration,
) (*DetectOutcome, error) {
	outcome := &DetectOutcome{Results: make(map[string]string, len(endpoints))}
	if len(endpoints) == 0 {
		return outcome, nil
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("detector timeout %s is not positive", timeout)
	}
	// Selection order is the registry's order (priority, namespace, name);
	// sort defensively so the round never depends on the caller's order.
	sortEndpoints(endpoints)

	type reply struct {
		endpoint *Endpoint
		message  *DetectResultMessage
	}
	replies := make(chan reply, len(endpoints))
	waiters := 0
	for _, endpoint := range endpoints {
		channel, err := endpoint.results.wait(message.ID)
		if err != nil {
			outcome.Results[endpoint.Key()] = DetectorResultDecline
			continue
		}
		if err := writeDetectWithin(endpoint, message, timeout); err != nil {
			endpoint.results.cancel(message.ID)
			outcome.Results[endpoint.Key()] = DetectorResultDecline
			continue
		}
		waiters++
		go func() {
			replies <- reply{endpoint: endpoint, message: <-channel}
		}()
	}
	if waiters == 0 {
		return outcome, nil
	}

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for answered := 0; answered < waiters; answered++ {
		select {
		case <-ctx.Done():
			for _, endpoint := range endpoints {
				endpoint.results.cancel(message.ID)
			}
			return nil, ErrDetectorRoundCancelled
		case <-deadline.C:
			for _, endpoint := range endpoints {
				if _, done := outcome.Results[endpoint.Key()]; !done {
					endpoint.results.cancel(message.ID)
					outcome.Results[endpoint.Key()] = DetectorResultTimeout
				}
			}
			// The forwarding goroutines still hold the replies channel; drain
			// them in the background so they exit.
			go func(remaining int) {
				for ; remaining > 0; remaining-- {
					<-replies
				}
			}(waiters - answered)
			answered = waiters - 1
		case reply := <-replies:
			if reply.message != nil && reply.message.Claim {
				outcome.Results[reply.endpoint.Key()] = DetectorResultClaim
			} else {
				outcome.Results[reply.endpoint.Key()] = DetectorResultDecline
			}
		}
	}

	// Pick the winner in selection order rather than arrival order: two
	// Parsers may both claim, and priority decides.
	for _, endpoint := range endpoints {
		if outcome.Results[endpoint.Key()] == DetectorResultClaim {
			outcome.Winner = endpoint
			break
		}
	}
	return outcome, nil
}

// writeDetectWithin writes one detect request with a write deadline, so a
// Parser whose registration connection is no longer being read (a stuck or
// crashed process) is treated as declining instead of stalling the round.
func writeDetectWithin(endpoint *Endpoint, message *DetectMessage, timeout time.Duration) error {
	if endpoint.connection != nil {
		_ = endpoint.connection.SetWriteDeadline(time.Now().Add(timeout))
	}
	return endpoint.codec.WriteDetect(message)
}
