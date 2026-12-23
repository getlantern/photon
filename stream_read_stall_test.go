package quic

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

// A read that times out no longer waits: a gap filled later held up nobody, so
// it mustn't grow the receive windows.
func TestTimedOutReadIsNotHeldUp(t *testing.T) {
	for _, timed := range []bool{true, false} {
		client, server := readPair(t, nil)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		sent, err := client.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sent.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		s, err := server.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 1)
		if _, err := s.Read(buf); err != nil {
			t.Fatal(err)
		}
		wait := 20 * time.Millisecond
		if timed {
			if err := s.SetReadDeadline(time.Now().Add(wait)); err != nil {
				t.Fatal(err)
			}
		} else {
			// The deadline comes while the read waits without one.
			time.AfterFunc(wait, func() { _ = s.SetReadDeadline(time.Now()) })
		}
		if _, err := s.Read(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal(err)
		}
		if err := server.waitReceive(ctx, func() (bool, error) {
			if err := s.ReceiveStream.recv.Push(101, make([]byte, 100), false); err != nil {
				return true, err
			}
			return true, s.ReceiveStream.recv.Push(1, make([]byte, 100), false)
		}); err != nil {
			t.Fatal(err)
		}
		if _, stalled := s.ReceiveStream.recv.GrowthState(); stalled != 0 {
			t.Errorf("deadline set first %t: %d bytes counted as held up after the read timed out", timed, stalled)
		}
	}
}
