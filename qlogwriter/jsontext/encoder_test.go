package jsontext

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"testing"
)

func encode(t *testing.T, tokens ...Token) string {
	t.Helper()
	var buf bytes.Buffer
	e := NewEncoder(&buf)
	for _, tok := range tokens {
		if err := e.WriteToken(tok); err != nil {
			t.Fatalf("WriteToken: %v", err)
		}
	}
	return buf.String()
}

func TestEncoderStructure(t *testing.T) {
	got := encode(t,
		BeginObject,
		String("a"), Int(-1),
		String("b"), BeginArray, Uint(math.MaxUint64), Float(1.5), True, False, Null, BeginObject, EndObject, BeginArray, EndArray, EndArray,
		String("c"), BeginObject, String("d"), String("e"), EndObject,
		EndObject,
		BeginArray, EndArray,
		String("top"),
	)
	want := `{"a":-1,"b":[18446744073709551615,1.5,true,false,null,{},[]],"c":{"d":"e"}}` + "\n[]\n\"top\"\n"
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// Strings and numbers come out as encoding/json writes them.
func TestEncoderMatchesEncodingJSON(t *testing.T) {
	strings := []string{"", "plain", `quote " backslash \ slash /`, "\n\r\t\b\f", "\x00\x01\x1f\x7f", "é∑😀", "\xff\xfe bad", "\u2028\u2029", "<>&"}
	for _, s := range strings {
		// encoding/json escapes <, > and & for HTML; qlog has no need to.
		var marshalled bytes.Buffer
		je := json.NewEncoder(&marshalled)
		je.SetEscapeHTML(false)
		if err := je.Encode(s); err != nil {
			t.Fatal(err)
		}
		want := marshalled.Bytes()
		if got := encode(t, String(s)); got != string(want) {
			t.Errorf("String(%q) = %s, want %s", s, got, want)
		}
	}
	floats := []float64{0, -0.0, 1, -1, 0.1, 1.5e-7, 1e-6, 123456789.125, 1e20, 1e21, 1.2345e300, -2.5e-300, math.SmallestNonzeroFloat64, math.MaxFloat64}
	for _, f := range floats {
		want, _ := json.Marshal(f)
		if got := encode(t, Float(f)); got != string(want)+"\n" {
			t.Errorf("Float(%v) = %s, want %s", f, got, want)
		}
	}
}

func TestEncoderRejectsInvalidSequences(t *testing.T) {
	for name, tokens := range map[string][]Token{
		"number as name":        {BeginObject, Int(1)},
		"object as name":        {BeginObject, BeginObject},
		"end array in object":   {BeginObject, EndArray},
		"end object in array":   {BeginArray, EndObject},
		"end object after name": {BeginObject, String("a"), EndObject},
		"end at top level":      {EndObject},
		"zero token":            {{}},
		"NaN":                   {Float(math.NaN())},
		"infinity":              {BeginArray, Float(math.Inf(1))},
	} {
		var buf bytes.Buffer
		e := NewEncoder(&buf)
		var err error
		for _, tok := range tokens {
			if err = e.WriteToken(tok); err != nil {
				break
			}
		}
		if err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	// A rejected value leaves no separator behind.
	var buf bytes.Buffer
	e := NewEncoder(&buf)
	for _, tok := range []Token{BeginArray, Int(1)} {
		_ = e.WriteToken(tok)
	}
	if e.WriteToken(Float(math.NaN())) == nil {
		t.Fatal("NaN accepted")
	}
	for _, tok := range []Token{Int(2), EndArray} {
		if err := e.WriteToken(tok); err != nil {
			t.Fatal(err)
		}
	}
	if buf.String() != "[1,2]\n" {
		t.Fatalf("got %s", buf.String())
	}
}

type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }

func TestEncoderWriteErrorSticks(t *testing.T) {
	boom := errors.New("boom")
	e := NewEncoder(failingWriter{boom})
	if err := e.WriteToken(Int(1)); !errors.Is(err, boom) {
		t.Fatalf("first write: %v", err)
	}
	if err := e.WriteToken(Int(2)); !errors.Is(err, boom) {
		t.Fatalf("after failure: %v", err)
	}
}

// Whatever tokens arrive, each completed top-level value is valid JSON.
func FuzzEncoder(f *testing.F) {
	f.Add([]byte{6, 3, 4, 8, 4, 9, 7})
	f.Fuzz(func(t *testing.T, ops []byte) {
		var buf bytes.Buffer
		e := NewEncoder(&buf)
		depth := 0
		for i, op := range ops {
			var tok Token
			switch op % 11 {
			case 0:
				tok = Null
			case 1:
				tok = Bool(op&16 != 0)
			case 2:
				tok = String(string(ops[i:min(i+3, len(ops))]))
			case 3:
				tok = Int(int64(op) - 128)
			case 4:
				tok = Uint(uint64(op) << 40)
			case 5:
				tok = Float(float64(op) / 7)
			case 6:
				tok = BeginObject
			case 7:
				tok = EndObject
			case 8:
				tok = BeginArray
			case 9:
				tok = EndArray
			case 10:
				tok = String("k")
			}
			before := buf.Len()
			if err := e.WriteToken(tok); err != nil {
				continue
			}
			switch tok.kind {
			case kindBeginObject, kindBeginArray:
				depth++
			case kindEndObject, kindEndArray:
				depth--
			}
			if depth == 0 && buf.Len() > before {
				if !json.Valid(buf.Bytes()[before:]) {
					t.Fatalf("invalid JSON value %q", buf.Bytes()[before:])
				}
			}
		}
	})
}

func TestEncoderWriteValue(t *testing.T) {
	var buf bytes.Buffer
	e := NewEncoder(&buf)
	for _, step := range []func() error{
		func() error { return e.WriteToken(BeginObject) },
		func() error { return e.WriteToken(String("a")) },
		func() error { return e.WriteValue(Value(`{"b":[1,2]}`)) },
		func() error { return e.WriteToken(String("c")) },
		func() error { return e.WriteValue(Value(`3`)) },
		func() error { return e.WriteToken(EndObject) },
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	if got := buf.String(); got != `{"a":{"b":[1,2]},"c":3}`+"\n" {
		t.Fatalf("got %s", got)
	}
	e = NewEncoder(&buf)
	if e.WriteValue(Value(`{"open":`)) == nil {
		t.Fatal("invalid value accepted")
	}
	if e.WriteValue(Value("\"\xff\"")) == nil {
		t.Fatal("a string with invalid UTF-8 accepted")
	}
	if err := e.WriteToken(BeginObject); err != nil {
		t.Fatal(err)
	}
	if e.WriteValue(Value(`1`)) == nil {
		t.Fatal("value accepted as an object member name")
	}
}
