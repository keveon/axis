package protocolcore

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"
)

// pipeEndpoint builds one registered endpoint over a real loopback TCP
// connection: a fake Parser listens, the "core" side dials it, exactly like
// a registration connection in production.
func pipeEndpoint(t *testing.T, parser string, namespace string, priority int32) (*Endpoint, *lineCodec) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		accepted <- connection
	}()
	coreSide, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { coreSide.Close() })
	parserSide := <-accepted
	t.Cleanup(func() { parserSide.Close() })
	endpoint := &Endpoint{
		Parser:     parser,
		Namespace:  namespace,
		Priority:   priority,
		CodecPort:  9000,
		PeerIP:     "127.0.0.1",
		codec:      newLineCodec(coreSide),
		connection: coreSide,
		results:    newResultRouter(),
	}
	// The production registration handler routes answers to waiting rounds;
	// mirror it so the rounds under test see the Parser's replies.
	go func() {
		for {
			result, err := endpoint.codec.ReadResult()
			if err != nil {
				endpoint.results.close()
				return
			}
			endpoint.results.deliver(result)
		}
	}()
	return endpoint, newLineCodec(parserSide)
}

// serveAnswers reads detect requests on the Parser side and answers with
// the given claim after the given delay. It returns a channel that receives
// the parsed request for assertions.
func serveAnswers(parser *lineCodec, claim bool, delay time.Duration) <-chan *DetectMessage {
	seen := make(chan *DetectMessage, 16)
	go func() {
		for {
			message, err := parser.ReadDetect()
			if err != nil {
				close(seen)
				return
			}
			seen <- message
			time.Sleep(delay)
			_ = parser.WriteResult(&DetectResultMessage{ID: message.ID, Claim: claim})
		}
	}()
	return seen
}

func TestRegistryOrdersByPriorityThenName(t *testing.T) {
	registry := NewRegistry()
	registry.Add(&Endpoint{Parser: "standard", Namespace: "sensors", Priority: 100, CodecPort: 9000, PeerIP: "10.0.0.2"})
	registry.Add(&Endpoint{Parser: "nwjc", Namespace: "sensors", Priority: 50, CodecPort: 9000, PeerIP: "10.0.0.3"})
	registry.Add(&Endpoint{Parser: "aaa", Namespace: "sensors", Priority: 100, CodecPort: 9000, PeerIP: "10.0.0.4"})
	registry.Add(&Endpoint{Parser: "zzz", Namespace: "other", Priority: 100, CodecPort: 9000, PeerIP: "10.0.0.5"})

	order := make([]string, 0)
	for _, endpoint := range registry.Endpoints() {
		order = append(order, endpoint.Namespace+"/"+endpoint.Parser)
	}
	want := []string{"sensors/nwjc", "other/zzz", "sensors/aaa", "sensors/standard"}
	for index := range want {
		if order[index] != want[index] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
	if registry.Len() != 4 {
		t.Fatalf("Len = %d, want 4", registry.Len())
	}
	counts := registry.RegisteredParsers()
	if counts["sensors/standard"] != 1 {
		t.Fatalf("RegisteredParsers = %v", counts)
	}
}

func TestRegistryReplacesAndRemoves(t *testing.T) {
	registry := NewRegistry()
	endpoint := &Endpoint{Parser: "nwjc", Namespace: "sensors", Priority: 100, CodecPort: 9000, PeerIP: "10.0.0.2"}
	registry.Add(endpoint)
	replacement := &Endpoint{Parser: "nwjc", Namespace: "sensors", Priority: 90, CodecPort: 9000, PeerIP: "10.0.0.2"}
	registry.Add(replacement)
	if registry.Len() != 1 {
		t.Fatalf("Len = %d after replacing the same address, want 1", registry.Len())
	}
	if got := registry.Endpoints()[0].Priority; got != 90 {
		t.Fatalf("Priority = %d, want the replacement's 90", got)
	}
	registry.Remove(replacement.Key())
	if registry.Len() != 0 || len(registry.RegisteredParsers()) != 0 {
		t.Fatalf("registry not empty after Remove: len=%d parsers=%v", registry.Len(), registry.RegisteredParsers())
	}
	registry.Remove("missing")
	if registry.Len() != 0 {
		t.Fatal("Remove of an unknown key changed the registry")
	}
}

func TestRegistryCountsReplicas(t *testing.T) {
	registry := NewRegistry()
	registry.Add(&Endpoint{Parser: "nwjc", Namespace: "sensors", CodecPort: 9000, PeerIP: "10.0.0.2"})
	registry.Add(&Endpoint{Parser: "nwjc", Namespace: "sensors", CodecPort: 9000, PeerIP: "10.0.0.3"})
	if got := registry.RegisteredParsers()["sensors/nwjc"]; got != 2 {
		t.Fatalf("replicas = %d, want 2", got)
	}
}

func TestDetectRoundSelectsLowestPriorityAmongClaims(t *testing.T) {
	low, lowParser := pipeEndpoint(t, "low", "sensors", 10)
	high, highParser := pipeEndpoint(t, "high", "sensors", 20)
	serveAnswers(lowParser, true, 0)
	serveAnswers(highParser, true, 0)

	outcome, err := runDetectRound(context.Background(), []*Endpoint{high, low}, &DetectMessage{ID: "r1", Fields: map[string]string{}}, time.Second)
	if err != nil {
		t.Fatalf("runDetectRound: %v", err)
	}
	if outcome.Winner != low {
		t.Fatalf("Winner = %v, want low", outcome.Winner)
	}
	if outcome.Results[low.Key()] != DetectorResultClaim || outcome.Results[high.Key()] != DetectorResultClaim {
		t.Fatalf("Results = %v", outcome.Results)
	}
}

func TestDetectRoundFirstClaimInOrderWinsEvenIfLaterAnswerArrivesFirst(t *testing.T) {
	first, firstParser := pipeEndpoint(t, "first", "sensors", 10)
	second, secondParser := pipeEndpoint(t, "second", "sensors", 20)
	serveAnswers(firstParser, true, 30*time.Millisecond)
	serveAnswers(secondParser, true, 0)

	outcome, err := runDetectRound(context.Background(), []*Endpoint{first, second}, &DetectMessage{ID: "r2"}, time.Second)
	if err != nil {
		t.Fatalf("runDetectRound: %v", err)
	}
	if outcome.Winner != first {
		t.Fatalf("Winner = %v, want first (priority decides, not arrival order)", outcome.Winner)
	}
}

func TestDetectRoundTreatsTimeoutAsNoClaim(t *testing.T) {
	silent, _ := pipeEndpoint(t, "silent", "sensors", 10)
	outcome, err := runDetectRound(context.Background(), []*Endpoint{silent}, &DetectMessage{ID: "r3"}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("runDetectRound: %v", err)
	}
	if outcome.Winner != nil {
		t.Fatalf("Winner = %v, want nil", outcome.Winner)
	}
	if outcome.Results[silent.Key()] != DetectorResultTimeout {
		t.Fatalf("Results = %v, want timeout", outcome.Results)
	}
}

func TestDetectRoundDeclineAndEmptyRegistry(t *testing.T) {
	declining, parser := pipeEndpoint(t, "declining", "sensors", 10)
	serveAnswers(parser, false, 0)
	outcome, err := runDetectRound(context.Background(), []*Endpoint{declining}, &DetectMessage{ID: "r4"}, time.Second)
	if err != nil {
		t.Fatalf("runDetectRound: %v", err)
	}
	if outcome.Winner != nil || outcome.Results[declining.Key()] != DetectorResultDecline {
		t.Fatalf("outcome = %+v, want decline and no winner", outcome)
	}

	empty, err := runDetectRound(context.Background(), nil, &DetectMessage{ID: "r5"}, time.Second)
	if err != nil || empty.Winner != nil {
		t.Fatalf("empty registry: outcome = %+v, err = %v", empty, err)
	}
}

func TestDetectRoundInterleavedRoundsOnOneParser(t *testing.T) {
	endpoint, parser := pipeEndpoint(t, "nwjc", "sensors", 10)
	seen := serveAnswers(parser, true, 0)

	rounds := make([]chan *DetectOutcome, 3)
	for index := range rounds {
		rounds[index] = make(chan *DetectOutcome, 1)
		go func(index int) {
			outcome, _ := runDetectRound(context.Background(), []*Endpoint{endpoint}, &DetectMessage{ID: "id-" + strconv.Itoa(index)}, time.Second)
			rounds[index] <- outcome
		}(index)
	}
	for index := range rounds {
		select {
		case outcome := <-rounds[index]:
			if outcome.Winner != endpoint {
				t.Fatalf("round %d: Winner = %v, want endpoint", index, outcome.Winner)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("round %d did not complete", index)
		}
	}
	for index := 0; index < 3; index++ {
		select {
		case <-seen:
		case <-time.After(time.Second):
			t.Fatalf("Parser saw only %d detect requests", index)
		}
	}
}

func TestDetectRoundContextCancel(t *testing.T) {
	silent, _ := pipeEndpoint(t, "silent", "sensors", 10)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(10 * time.Millisecond); cancel() }()
	if _, err := runDetectRound(ctx, []*Endpoint{silent}, &DetectMessage{ID: "r6"}, time.Second); err == nil {
		t.Fatal("runDetectRound with a cancelled context succeeded, want error")
	}
}

func TestDetectRoundRejectsNonPositiveTimeout(t *testing.T) {
	if _, err := runDetectRound(context.Background(), []*Endpoint{{}}, &DetectMessage{ID: "r7"}, 0); err == nil {
		t.Fatal("runDetectRound with timeout 0 succeeded, want error")
	}
}

func TestEndpointAddress(t *testing.T) {
	endpoint := &Endpoint{PeerIP: "10.0.0.5", CodecPort: 9001}
	if endpoint.CodecAddress() != "10.0.0.5:9001" {
		t.Fatalf("CodecAddress = %s", endpoint.CodecAddress())
	}
	v6 := &Endpoint{PeerIP: "fd00::1", CodecPort: 9000}
	if v6.CodecAddress() != "[fd00::1]:9000" {
		t.Fatalf("CodecAddress = %s, want bracketed IPv6", v6.CodecAddress())
	}
}
