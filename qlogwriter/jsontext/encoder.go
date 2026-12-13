// Package jsontext writes JSON a token at a time, with only what qlog
// serialization needs. Its API follows the token-level part of the standard
// library's encoding/json/jsontext: NewEncoder, Encoder.WriteToken, and Token
// values built by String, Int, Uint, Float, Bool and the delimiter variables.
package jsontext

import (
	"encoding/json"
	"errors"
	"io"
	"math"
	"strconv"
	"unicode/utf8"
)

type kind uint8

const (
	kindInvalid kind = iota
	kindNull
	kindBool
	kindString
	kindInt
	kindUint
	kindFloat
	kindBeginObject
	kindEndObject
	kindBeginArray
	kindEndArray
)

// Token is one JSON token: a literal, a string, a number, or an object or
// array delimiter. The zero Token is invalid.
type Token struct {
	kind kind
	b    bool
	s    string
	i    int64
	u    uint64
	f    float64
}

// String returns a string token.
func String(s string) Token { return Token{kind: kindString, s: s} }

// Int returns a signed integer token.
func Int(i int64) Token { return Token{kind: kindInt, i: i} }

// Uint returns an unsigned integer token.
func Uint(u uint64) Token { return Token{kind: kindUint, u: u} }

// Float returns a number token. NaN and infinities have no JSON form, and
// writing one fails.
func Float(f float64) Token { return Token{kind: kindFloat, f: f} }

// Bool returns true or false.
func Bool(b bool) Token { return Token{kind: kindBool, b: b} }

var (
	// Null is the JSON null literal.
	Null = Token{kind: kindNull}
	// True and False are the JSON boolean literals.
	True  = Bool(true)
	False = Bool(false)
	// BeginObject, EndObject, BeginArray and EndArray delimit objects and
	// arrays.
	BeginObject = Token{kind: kindBeginObject}
	EndObject   = Token{kind: kindEndObject}
	BeginArray  = Token{kind: kindBeginArray}
	EndArray    = Token{kind: kindEndArray}
)

var (
	errInvalidToken = errors.New("jsontext: invalid token")
	errNameNeeded   = errors.New("jsontext: object member name must be a string")
	errUnbalanced   = errors.New("jsontext: unbalanced delimiter")
	errNonFinite    = errors.New("jsontext: NaN or infinite number")
)

// frame is one open object or array.
type frame struct {
	object bool
	count  int // values (arrays) or name and value tokens (objects) written
}

// Encoder writes a stream of JSON values to an io.Writer, each top-level value
// followed by a newline. It buffers each top-level value and writes it once
// complete. An Encoder isn't safe for concurrent use.
type Encoder struct {
	w     io.Writer
	buf   []byte
	stack []frame
	err   error
}

// NewEncoder returns an Encoder writing to w.
func NewEncoder(w io.Writer) *Encoder { return &Encoder{w: w} }

// StackDepth reports how many objects and arrays are open: zero between
// top-level values.
func (e *Encoder) StackDepth() int { return len(e.stack) }

// Value is the encoding of one JSON value.
type Value []byte

var errInvalidValue = errors.New("jsontext: invalid JSON value")

// WriteValue writes v, which must be one valid JSON value in UTF-8, as the
// next value. (json.Valid alone accepts invalid UTF-8 inside strings, which
// JSON text may not contain: RFC 8259 section 8.1.)
func (e *Encoder) WriteValue(v Value) error {
	if e.err != nil {
		return e.err
	}
	if !json.Valid(v) || !utf8.Valid(v) {
		return errInvalidValue
	}
	if n := len(e.stack); n > 0 {
		top := &e.stack[n-1]
		if top.object && top.count%2 == 0 {
			return errNameNeeded
		}
		switch {
		case top.object:
			e.buf = append(e.buf, ':')
		case top.count > 0:
			e.buf = append(e.buf, ',')
		}
	}
	e.buf = append(e.buf, v...)
	return e.afterValue()
}

// WriteToken writes the next token. It reports an error for a token that
// can't follow the ones before it, such as a non-string object member name or
// an unmatched end delimiter, and for a write to the underlying writer that
// fails; after a write error every call fails.
func (e *Encoder) WriteToken(t Token) error {
	if e.err != nil {
		return e.err
	}
	var top *frame
	if n := len(e.stack); n > 0 {
		top = &e.stack[n-1]
	}
	if t.kind == kindEndObject || t.kind == kindEndArray {
		// An object can't end between a name and its value.
		if top == nil || top.object != (t.kind == kindEndObject) || (top.object && top.count%2 == 1) {
			return errUnbalanced
		}
		if t.kind == kindEndObject {
			e.buf = append(e.buf, '}')
		} else {
			e.buf = append(e.buf, ']')
		}
		e.stack = e.stack[:len(e.stack)-1]
		return e.afterValue()
	}
	name := top != nil && top.object && top.count%2 == 0
	if name && t.kind != kindString {
		return errNameNeeded
	}
	mark := len(e.buf)
	if top != nil {
		switch {
		case top.object && !name:
			e.buf = append(e.buf, ':')
		case top.count > 0:
			e.buf = append(e.buf, ',')
		}
	}
	switch t.kind {
	case kindNull:
		e.buf = append(e.buf, "null"...)
	case kindBool:
		e.buf = strconv.AppendBool(e.buf, t.b)
	case kindString:
		e.buf = appendString(e.buf, t.s)
	case kindInt:
		e.buf = strconv.AppendInt(e.buf, t.i, 10)
	case kindUint:
		e.buf = strconv.AppendUint(e.buf, t.u, 10)
	case kindFloat:
		if math.IsNaN(t.f) || math.IsInf(t.f, 0) {
			e.buf = e.buf[:mark]
			return errNonFinite
		}
		e.buf = appendFloat(e.buf, t.f)
	case kindBeginObject, kindBeginArray:
		if t.kind == kindBeginObject {
			e.buf = append(e.buf, '{')
		} else {
			e.buf = append(e.buf, '[')
		}
		// The enclosing frame counts this value when it ends (afterValue).
		e.stack = append(e.stack, frame{object: t.kind == kindBeginObject})
		return nil
	default:
		e.buf = e.buf[:mark]
		return errInvalidToken
	}
	if name {
		top.count++
		return nil
	}
	return e.afterValue()
}

// afterValue counts a completed value in the enclosing frame, or writes out a
// completed top-level value and its newline.
func (e *Encoder) afterValue() error {
	if n := len(e.stack); n > 0 {
		e.stack[n-1].count++
		return nil
	}
	e.buf = append(e.buf, '\n')
	_, err := e.w.Write(e.buf)
	e.buf = e.buf[:0]
	if err != nil {
		e.err = err
	}
	return err
}

// appendFloat writes f as encoding/json does: plain decimal for moderate
// magnitudes, exponent form otherwise.
func appendFloat(b []byte, f float64) []byte {
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	b = strconv.AppendFloat(b, f, format, -1, 64)
	if format == 'e' {
		// Shorten e-09 to e-9, as encoding/json does.
		if n := len(b); n >= 4 && b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
			b[n-2] = b[n-1]
			b = b[:n-1]
		}
	}
	return b
}

const hex = "0123456789abcdef"

// appendString writes s as a JSON string. Each invalid UTF-8 byte becomes
// U+FFFD.
// U+2028 and U+2029 are escaped, as encoding/json does, so the output is also
// valid JavaScript.
func appendString(b []byte, s string) []byte {
	b = append(b, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' {
				i++
				continue
			}
			b = append(b, s[start:i]...)
			switch c {
			case '"', '\\':
				b = append(b, '\\', c)
			case '\n':
				b = append(b, '\\', 'n')
			case '\r':
				b = append(b, '\\', 'r')
			case '\t':
				b = append(b, '\\', 't')
			case '\b':
				b = append(b, '\\', 'b')
			case '\f':
				b = append(b, '\\', 'f')
			default:
				b = append(b, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			b = append(b, s[start:i]...)
			b = append(b, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			b = append(b, s[start:i]...)
			b = append(b, '\\', 'u', '2', '0', '2', hex[r&0xf])
			i += size
			start = i
			continue
		}
		i += size
	}
	b = append(b, s[start:]...)
	return append(b, '"')
}
