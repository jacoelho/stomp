package stomp

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jacoelho/stomp/internal/session"
	"github.com/jacoelho/stomp/stomptext"
)

// silentBroker returns the client end of a connection whose other end answers
// CONNECT and then reads without ever answering.
func silentBroker() net.Conn {
	clientEnd, brokerEnd := net.Pipe()
	go func() {
		if _, err := stomptext.NewDecoder(brokerEnd).ReadFrame(); err != nil {
			return
		}
		if _, err := brokerEnd.Write([]byte("CONNECTED\nversion:1.2\nheart-beat:0,0\n\n\x00")); err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, brokerEnd)
	}()
	return clientEnd
}

func TestOnceCloseBeginsOnlyClosedIsRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := silentBroker()
		c, err := Open(context.Background(), func(context.Context, int) (net.Conn, error) { return conn, nil })
		if err != nil {
			t.Fatal(err)
		}
		closed := make(chan struct{})
		go func() {
			defer close(closed)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = c.Close(ctx)
		}()
		synctest.Wait()
		c.mu.Lock()
		c.setStateLocked(Waiting, errors.New("the session ended"))
		c.mu.Unlock()
		if ch, _ := c.WatchState(); ch.State != Connected {
			t.Errorf("state %v recorded while Close waits for its receipt; want connected kept until closed (RCN-16)", ch.State)
		}
		<-closed
		if ch, _ := c.WatchState(); ch.State != Closed {
			t.Errorf("state %v after Close returned; want closed (RCN-16)", ch.State)
		}
	})
}

func TestFrameThatFailsToEncodeEndsTheSessionWithItsError(t *testing.T) {
	clientEnd := silentBroker()
	dials := 0
	dial := func(context.Context, int) (net.Conn, error) {
		if dials++; dials > 1 {
			return nil, errors.New("no second connection")
		}
		return clientEnd, nil
	}
	c, err := Open(t.Context(), dial, Backoff(time.Hour, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	_, ended := c.WatchState()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = c.Close(ctx)
	}()

	c.mu.Lock()
	failed := c.bufferLocked(session.Frame{Command: stomptext.Subscribe, Body: []byte("a SUBSCRIBE takes no body")})
	c.mu.Unlock()
	if !errors.Is(failed, stomptext.ErrBodyNotAllowed) {
		t.Fatalf("buffering a frame that cannot be encoded = %v; want ErrBodyNotAllowed", failed)
	}
	select {
	case <-ended:
		if ch, _ := c.WatchState(); ch.State != Waiting || !errors.Is(ch.Err, stomptext.ErrBodyNotAllowed) {
			t.Errorf("the Client is %v (%v); want waiting with the encoding error (CON-33)", ch.State, ch.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the session outlived a frame it recorded but could not write (CON-33)")
	}
}
