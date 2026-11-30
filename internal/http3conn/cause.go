package http3conn

import "context"

// ancestorCauseFirst wraps cancel, which ends a context derived from each of
// ancestors, so that once one of them has ended, the first that has supplies
// the cause instead of err. Go cancels a context tree by walking it, and
// context.AfterFunc callbacks start while the walk goes on: the server's
// connection close is one, and the request loop it ends cancels its requests
// with the close error, possibly before the walk reaches them. The cause that
// ended the ancestor, a server's shutdown cause say, is the one its
// descendants report. Pass the ancestor that is certainly done by then: the
// nearest is not, if the walk hasn't reached it.
func ancestorCauseFirst(cancel context.CancelCauseFunc, ancestors ...context.Context) context.CancelCauseFunc {
	return func(err error) {
		for _, ancestor := range ancestors {
			if ancestor.Err() != nil {
				err = context.Cause(ancestor)
				break
			}
		}
		cancel(err)
	}
}
