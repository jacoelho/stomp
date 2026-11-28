package stomptext

import (
	"bytes"
	"fmt"
)

// AppendFrame appends the encoding of a frame in protocol version v to dst and
// returns the extended buffer. It writes exactly the given headers, escaping
// them as the command and version require, and never adds content-length.
//
// It fails, returning dst unchanged, when the command is unknown, a body is
// given for a command that forbids one, a header cannot be represented, a
// content-length header disagrees with the body, the body contains NUL
// without a content-length header, or the version is unknown
// (ErrUnknownVersion).
func AppendFrame(dst []byte, v Version, cmd Command, headers []Header, body []byte) ([]byte, error) {
	e, err := newEncoding(v, cmd, body)
	if err != nil {
		return dst, err
	}
	out, hasLength := e.appendCommand(dst), false
	for _, h := range headers {
		if out, hasLength, err = appendHeader(out, e, hasLength, h.Name, h.Value); err != nil {
			return dst, err
		}
	}
	return appendBody(dst, out, hasLength, body)
}

// AppendTo appends the encoding of f in protocol version v to dst and returns
// the extended buffer, as AppendFrame does for f's command, headers and body.
// v need not be the version f was decoded in. It fails as AppendFrame does,
// returning dst unchanged.
func (f Frame) AppendTo(dst []byte, v Version) ([]byte, error) {
	body := f.Body()
	e, err := newEncoding(v, f.cmd, body)
	if err != nil {
		return dst, err
	}
	out, hasLength := e.appendCommand(dst), false
	for _, h := range f.fields {
		if out, hasLength, err = appendHeader(out, e, hasLength, f.raw[h.name.lo:h.name.hi], f.raw[h.value.lo:h.value.hi]); err != nil {
			return dst, err
		}
	}
	return appendBody(dst, out, hasLength, body)
}

// encoding holds what every header of one frame is encoded against.
type encoding struct {
	special *[256]bool
	cmd     Command
	bodyLen int
	v       Version
	escaped bool
}

func newEncoding(v Version, cmd Command, body []byte) (encoding, error) {
	if !v.known() {
		return encoding{}, fmt.Errorf("stomptext: encoding in version %v: %w", v, ErrUnknownVersion)
	}
	if !cmd.known() {
		return encoding{}, fmt.Errorf("stomptext: command %q: %w", cmd, ErrUnknownCommand)
	}
	if len(body) > 0 && !cmd.bodyAllowed() {
		return encoding{}, fmt.Errorf("stomptext: %s: %w", cmd, ErrBodyNotAllowed)
	}
	special := &special12
	if v == Version11 {
		special = &special11
	}
	return encoding{v: v, cmd: cmd, escaped: cmd.escaped(), special: special, bodyLen: len(body)}, nil
}

func (e encoding) appendCommand(dst []byte) []byte {
	return append(append(dst, e.cmd...), '\n')
}

// appendHeader appends one header line to out. hasLength reports whether an
// earlier header was content-length; the result reports it for the next.
func appendHeader[T ~string | ~[]byte](out []byte, e encoding, hasLength bool, name, value T) ([]byte, bool, error) {
	if len(name) == 0 {
		return out, hasLength, fmt.Errorf("stomptext: empty header name: %w", ErrInvalidHeader)
	}
	if !hasLength && string(name) == HeaderContentLength {
		hasLength = true
		if n, ok := parseLength(value); !ok || n != e.bodyLen || (len(value) > 1 && value[0] == '0') {
			return out, hasLength, fmt.Errorf("stomptext: content-length %q for a %d-octet body: %w", value, e.bodyLen, ErrInvalidContentLength)
		}
	}
	ok := true
	if e.escaped {
		out = appendEscaped(out, e.special, name)
		out = append(out, ':')
		out = appendEscaped(out, e.special, value)
	} else {
		out, ok = appendRaw(out, e.v, name, true)
		out = append(out, ':')
		if ok {
			out, ok = appendRaw(out, e.v, value, false)
		}
	}
	if !ok {
		return out, hasLength, fmt.Errorf("stomptext: %s header %q cannot be represented without escaping: %w", e.cmd, name, ErrInvalidHeader)
	}
	return append(out, '\n'), hasLength, nil
}

// appendBody ends the header section of out and appends body, or returns dst
// when the body cannot be delimited.
func appendBody(dst, out []byte, hasLength bool, body []byte) ([]byte, error) {
	if !hasLength && bytes.IndexByte(body, 0) >= 0 {
		return dst, fmt.Errorf("stomptext: %w", ErrNULInBody)
	}
	out = append(out, '\n')
	out = append(out, body...)
	return append(out, 0), nil
}

// special12 and special11 mark the octets header escaping replaces; 1.1 has no
// CR escape and carries CR as an ordinary octet.
var (
	special12 = [256]bool{'\\': true, '\r': true, '\n': true, ':': true}
	special11 = [256]bool{'\\': true, '\n': true, ':': true}
)

// appendRaw copies s for a frame without escaping, reporting false if s holds
// an octet that would break the line or, for names, the colon separator.
func appendRaw[T ~string | ~[]byte](dst []byte, v Version, s T, name bool) ([]byte, bool) {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c == '\n' || (c == '\r' && v == Version12) || (name && c == ':') {
			return dst, false
		}
	}
	return append(dst, s...), true
}

// appendEscaped copies runs of ordinary octets in bulk and escapes the rest.
func appendEscaped[T ~string | ~[]byte](dst []byte, special *[256]bool, s T) []byte {
	run := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !special[c] {
			continue
		}
		dst = append(dst, s[run:i]...)
		run = i + 1
		switch c {
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\n':
			dst = append(dst, '\\', 'n')
		case ':':
			dst = append(dst, '\\', 'c')
		}
	}
	return append(dst, s[run:]...)
}
