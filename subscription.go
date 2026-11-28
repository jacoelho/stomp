package stomp

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/jacoelho/stomp/internal/session"
)

// Subscription receives the messages of one STOMP subscription. It is safe
// for concurrent use; concurrent ReadMessage calls receive distinct messages.
type Subscription struct {
	err       error // why it ended; nil while active
	c         *Client
	signal    chan struct{} // closed when a message arrives or the subscription ends
	id        string
	req       SubscribeRequest
	q         messageQueue
	mu        sync.Mutex // guards q, signal and err
	mode      session.Mode
	confirmed bool // guarded by c.mu; set by a SUBSCRIBE receipt or a delivery (SUB-48)
}

func newSubscription(c *Client, r SubscribeRequest, mode session.Mode) *Subscription {
	s := &Subscription{c: c, id: r.ID, req: r, mode: mode, q: messageQueue{capacity: r.Capacity}}
	if r.EndOnOverflow {
		s.q.arenaLimit = r.CapacityBytes + r.CapacityBytes/4
	}
	return s
}

// ID returns the STOMP subscription id.
func (s *Subscription) ID() string { return s.id }

// push queues m with a copy of body, reporting false when EndOnOverflow is
// set and m does not fit (specs/subscribe.md SUB-8, SUB-45).
func (s *Subscription) push(m Message, body []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.req.EndOnOverflow && (s.q.len() >= s.req.Capacity || s.q.bytes+len(body) > s.req.CapacityBytes) {
		return false
	}
	s.q.push(m, body)
	s.notifyLocked()
	return true
}

// end records why the subscription ended. Queued messages stay for
// ReadMessage (SUB-14).
func (s *Subscription) end(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil {
		s.err = err
	}
	s.notifyLocked()
}

func (s *Subscription) endedWith(err error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err == err
}

func (s *Subscription) notifyLocked() {
	if s.signal != nil {
		close(s.signal)
		s.signal = nil
	}
}

// ReadMessage stores the next message in *m, waiting until one arrives, the
// subscription ends, or ctx ends. After the subscription ends, queued messages
// are still stored before the error is returned. The body is copied into the
// storage of m.Body when it is large enough, so a caller that reuses m
// receives bodies without allocating, and every copy of *m sharing that
// storage sees the new body; to keep a message, read the next into a new
// Message. m.Headers is replaced, not reused. On error *m is unchanged. In
// AckAuto mode ReadMessage acknowledges the message it stores. A nil m returns
// ErrInvalidRequest.
func (s *Subscription) ReadMessage(ctx context.Context, m *Message) error {
	if m == nil {
		return fmt.Errorf("%w: nil Message", ErrInvalidRequest)
	}
	for {
		s.mu.Lock()
		if s.q.pop(m) {
			s.mu.Unlock()
			if m.auto {
				s.autoAck(*m)
			}
			return nil
		}
		if s.err != nil {
			err := s.err
			s.mu.Unlock()
			return err
		}
		if s.signal == nil {
			s.signal = make(chan struct{})
		}
		ch := s.signal
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Ack acknowledges m without waiting for the broker. In AckClient mode it
// also acknowledges every earlier message of the subscription.
func (s *Subscription) Ack(ctx context.Context, m Message) error { return s.ack(ctx, m, false, false) }

// AckWait acknowledges m and waits for the broker's receipt. In STOMP 1.2 the
// receipt also confirms the broker received every frame sent before it.
func (s *Subscription) AckWait(ctx context.Context, m Message) error {
	return s.ack(ctx, m, false, true)
}

// Nack rejects m without waiting for the broker.
func (s *Subscription) Nack(ctx context.Context, m Message) error { return s.ack(ctx, m, true, false) }

// NackWait rejects m and waits for the broker's receipt.
func (s *Subscription) NackWait(ctx context.Context, m Message) error {
	return s.ack(ctx, m, true, true)
}

// autoAck buffers the acknowledgement of a message ReadMessage is storing,
// without waiting: not for ctx, because a message stored but never
// acknowledged would hold broker credit for the rest of the session (SUB-32),
// and not for WriteBufferLimit, so ReadMessage returns when its ctx ends. When the session that
// delivered m ended, or the Client closed, m stays unacknowledged and the
// broker redelivers it, which at-least-once delivery permits (SUB-29).
func (s *Subscription) autoAck(m Message) {
	c := s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.life != running || c.sess == nil {
		return
	}
	f, _, err := c.sess.Ack(m.ack, false, false)
	switch {
	case err == nil:
		// A frame that fails to encode ends the session, which reports the error.
		_ = c.bufferLocked(f)
	case !errors.Is(err, ErrStaleAck):
		c.failSessionLocked(fmt.Errorf("stomp: internal: automatic acknowledgement of a message ReadMessage stored: %w", err))
	}
}

func (s *Subscription) ack(ctx context.Context, m Message, nack, wait bool) error {
	if s.req.Ack == AckAuto {
		return ErrAutoAck
	}
	if m.owner != s.c || m.ack.Sub != s.id {
		return ErrWrongSubscription
	}
	_, w, err := enqueue(s.c, ctx, 0, ErrStaleAck, nil, func(sess *session.Session) (session.Frame, string, struct{}, error) {
		f, r, err := sess.Ack(m.ack, nack, wait)
		return f, r, struct{}{}, err
	})
	if err != nil {
		return err
	}
	return w.wait(ctx)
}

// Unsubscribe ends the subscription and waits for the broker's receipt;
// ReadMessage still stores the messages already queued (specs/subscribe.md SUB-14). The
// subscription is not re-established after a reconnect even when the outcome
// is unknown.
func (s *Subscription) Unsubscribe(ctx context.Context) error {
	c := s.c
	c.mu.Lock()
	if c.life != running {
		c.mu.Unlock()
		return ErrClosed
	}
	if c.subs[s.id] != s {
		c.mu.Unlock()
		return nil
	}
	r, err := c.unsubscribeLocked(s, ErrUnsubscribed)
	if err != nil || r == "" {
		c.mu.Unlock()
		return cmp.Or(err, fmt.Errorf("%w: not connected; the broker may keep a durable subscription", ErrOutcomeUnknown))
	}
	w := c.waitLocked(r)
	c.mu.Unlock()
	return w.wait(ctx)
}
