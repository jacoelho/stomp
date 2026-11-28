// Package opts holds the option set shared by stomptext and stomp.
package opts

import (
	"errors"
	"fmt"
	"time"
)

// ErrInvalid is wrapped by the error an invalid option records.
var ErrInvalid = errors.New("invalid option")

// Struct is the resolved configuration. Fields are read by stomptext and stomp only.
type Struct struct {
	// Err is why the first invalid option was rejected. The function the
	// options were passed to reports it.
	Err              error
	PrefetchHeader   string // SUBSCRIBE header carrying Capacity; empty writes none
	ClientID         string
	Host             string
	Login            string
	Passcode         string
	Versions         []uint8 // stomptext.Version values, ascending; opts cannot import stomptext
	HeartbeatExpect  time.Duration
	MaxFrameSize     int
	MaxHeaderBytes   int
	HandshakeTimeout time.Duration
	HeartbeatSend    time.Duration
	WriteTimeout     time.Duration
	WriteBufferLimit int
	BaseBackoff      time.Duration
	MaxBackoff       time.Duration
	MaxAttempts      int
	MaxHeaderCount   int
}

// Default returns the documented defaults (specs/frame.md FRM-19, specs/connection.md, specs/reconnect.md).
func Default() Struct {
	return Struct{
		MaxFrameSize:     4 << 20,
		MaxHeaderCount:   128,
		MaxHeaderBytes:   64 << 10,
		Versions:         []uint8{11, 12},
		Host:             "/",
		HeartbeatSend:    10 * time.Second,
		HeartbeatExpect:  10 * time.Second,
		HandshakeTimeout: 10 * time.Second,
		WriteTimeout:     10 * time.Second,
		WriteBufferLimit: 1 << 20,
		BaseBackoff:      100 * time.Millisecond,
		MaxBackoff:       30 * time.Second,
	}
}

// Options is implemented only by Func and Struct, so callers outside the module cannot forge options.
type Options interface {
	JoinInto(*Struct)
}

// JoinInto replaces dst with s, so a resolved Struct passes on whole as one
// option: stomp hands its decoder every option Open was given. An error dst
// already recorded stays.
func (s Struct) JoinInto(dst *Struct) {
	if dst.Err != nil {
		s.Err = dst.Err
	}
	*dst = s
}

// Func adapts a setter to Options.
type Func func(*Struct)

// JoinInto applies f.
func (f Func) JoinInto(s *Struct) { f(s) }

// Invalid returns the option a constructor returns for a value it rejects. It
// changes no setting and records the reason, wrapping ErrInvalid.
func Invalid(format string, args ...any) Options {
	err := fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
	return Func(func(s *Struct) {
		if s.Err == nil {
			s.Err = err
		}
	})
}

// Resolve applies opts in order over the defaults; later options win. A nil
// option is invalid.
func Resolve(opts []Options) Struct {
	s := Default()
	for _, o := range opts {
		if o == nil {
			o = Invalid("nil option")
		}
		o.JoinInto(&s)
	}
	return s
}
