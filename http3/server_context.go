package http3

import (
	"context"
	"net/http"

	quic "github.com/getlantern/photon"
)

type contextKey struct{ name string }

func (k *contextKey) String() string { return "quic-go/http3 context value " + k.name }

// ServerContextKey identifies the *Server serving a handler's connection.
var ServerContextKey = &contextKey{name: "http3-server"}

// RemoteAddrContextKey identifies the connection's remote net.Addr at setup.
var RemoteAddrContextKey = &contextKey{name: "remote-addr"}

// connectionContext builds a connection's context from base. end, when not
// nil, ends a context ConnContext selected with a cause, at once: base reaches
// it only through an AfterFunc, which can run after the server has already
// closed the connection.
func (s *Server) connectionContext(base context.Context, conn *quic.Conn) (ctx context.Context, cleanup func(), end context.CancelCauseFunc) {
	ctx = context.WithValue(base, ServerContextKey, s)
	ctx = context.WithValue(ctx, http.LocalAddrContextKey, conn.LocalAddr())
	ctx = context.WithValue(ctx, RemoteAddrContextKey, conn.RemoteAddr())
	if s.ConnContext == nil {
		return ctx, func() {}, nil
	}
	selected := s.ConnContext(ctx, conn)
	if selected == nil {
		panic("http3: ConnContext returned nil")
	}
	return bindServerContext(base, selected)
}

// A callback may replace rather than derive its context. Keep server/transport
// shutdown authoritative even then, while retaining callback values, deadlines
// and cancellation. No locks are held while invoking application code.
func bindServerContext(base, selected context.Context) (context.Context, func(), context.CancelCauseFunc) {
	ctx, cancel := context.WithCancelCause(selected)
	done := make(chan struct{})
	stop := context.AfterFunc(base, func() { defer close(done); cancel(context.Cause(base)) })
	if base.Err() != nil {
		cancel(context.Cause(base))
	}
	return ctx, func() {
			if !stop() {
				<-done
			}
			cancel(context.Canceled)
		}, func(err error) {
			// The cause base ended with, if it has, is the one to report:
			// a shutdown's own cause must not replace it.
			if base.Err() != nil {
				err = context.Cause(base)
			}
			cancel(err)
		}
}
