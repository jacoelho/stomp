package stomp

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jacoelho/stomp/internal/session"
)

func newSubscriptionForTest() *Subscription {
	return newSubscription(nil, SubscribeRequest{ID: "q", Capacity: 8, CapacityBytes: 1 << 30}, session.ClientIndividual)
}

func TestReadMessageIntoAReusedMessageAllocatesNoBody(t *testing.T) {
	s := newSubscriptionForTest()
	ctx := context.Background()
	body := bytes.Repeat([]byte("x"), 4096)
	var m Message
	s.push(Message{}, body)
	if err := s.ReadMessage(ctx, &m); err != nil {
		t.Fatal(err)
	}
	storage := &m.Body[0]
	allocs := testing.AllocsPerRun(100, func() {
		s.push(Message{}, body[:100])
		if err := s.ReadMessage(ctx, &m); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Errorf("push and ReadMessage allocated %v times per message, want 0", allocs)
	}
	if &m.Body[0] != storage || !bytes.Equal(m.Body, body[:100]) {
		t.Errorf("ReadMessage did not reuse m.Body's storage for a 100-octet body")
	}
}

func TestMessageReadIntoANewMessageIsNotModifiedByLaterReads(t *testing.T) {
	s := newSubscriptionForTest()
	ctx := context.Background()
	s.push(Message{}, []byte("first"))
	s.push(Message{}, []byte("second"))
	kept, err := readNew(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	m := Message{Body: make([]byte, 0, 64)}
	if err := s.ReadMessage(ctx, &m); err != nil {
		t.Fatal(err)
	}
	s.push(Message{}, []byte("third!"))
	if err := s.ReadMessage(ctx, &m); err != nil {
		t.Fatal(err)
	}
	if string(kept.Body) != "first" {
		t.Errorf("body returned by ReadMessage = %q after later reads, want %q", kept.Body, "first")
	}
}

func TestReadMessageLeavesTheMessageUnchangedOnError(t *testing.T) {
	s := newSubscriptionForTest()
	s.end(ErrUnsubscribed)
	m := Message{ID: "kept", Body: []byte("body")}
	if err := s.ReadMessage(context.Background(), &m); !errors.Is(err, ErrUnsubscribed) {
		t.Fatalf("ReadMessage = %v, want ErrUnsubscribed", err)
	}
	if m.ID != "kept" || string(m.Body) != "body" {
		t.Errorf("message after error = %+v, want it unchanged", m)
	}
}

func TestArenaStaysNearCapacityBytesWithEndOnOverflow(t *testing.T) {
	const capacityBytes = 1 << 20
	s := newSubscription(nil, SubscribeRequest{ID: "q", Capacity: 1 << 20, CapacityBytes: capacityBytes, EndOnOverflow: true}, session.ClientIndividual)
	ctx := context.Background()
	body := make([]byte, 1000)
	peak := 0
	for i := range 20000 {
		for s.push(Message{}, body) {
			peak = max(peak, cap(s.q.arena))
		}
		for range 1 + i%50 {
			if _, err := readNew(ctx, s); err != nil {
				t.Fatal(err)
			}
		}
	}
	if limit := capacityBytes + capacityBytes/4; peak > limit {
		t.Errorf("arena peaked at %d octets with CapacityBytes %d, want at most %d", peak, capacityBytes, limit)
	}
}

func readNew(ctx context.Context, s *Subscription) (Message, error) {
	var m Message
	err := s.ReadMessage(ctx, &m)
	return m, err
}
