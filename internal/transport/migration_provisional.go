package transport

// RFC 9000 §9.3: a newer non-probing packet from a new peer address means
// the peer has migrated there, and an endpoint that permits it MUST send to
// that address from then on while it validates it. Until then the address
// gets only its anti-amplification allowance (§9.3.1), and if validation
// fails the endpoint MUST go back to the last validated address (§9.3.2).
// commitPeerRebinding completes the move once the address is validated.
//
// Photon does this for a peer that rebinds its port on the CID it already
// used: a NAT rebinding. A move on a fresh CID still waits for validation,
// because sending there first would give the new CID a past on the old
// address if the move were reverted (§9.5). So does a move to another IP:
// its commit resets recovery (§9.4), which would count the data sent there
// provisionally as lost, and its path's size is unknown.

// provisionable reports whether c is the nominated candidate sending can
// move to before validation.
func (m *migrationSelection) provisionable(c *migrationCandidate) bool {
	return c != nil && c == m.candidate && !c.preferred && !c.freshCID && c.tuple.remote.Addr() == m.validated.remote.Addr() && c.tuple.local == m.validated.local && c.validation.state == PathValidating && (!c.requiresNomination || m.candidateNominated)
}

// liftProvisional carries a provisional candidate's lifted amplification
// limit to the path's budget: a response to even a short probe proves the
// address (RFC 9000 §8.2.3), and without the lift ordinary data could keep
// the allowance below the 1200 bytes the full-size probe needs (§8.2.1).
func (m *migrationSelection) liftProvisional(app *pathApplication) {
	if m != nil && m.provisional != nil && m.provisional.budget.Validated() {
		app.budget.Validate()
	}
}

// settlePeerAddress points the path's sending address at the nominated
// candidate, if it may send there before validation, and otherwise at the
// last validated address. While the candidate's address is unvalidated the
// path sends within its amplification budget; the validated budget is kept
// to restore on the way back.
func (c *Conn) settlePeerAddress(id uint64, app *pathApplication) {
	m := app.migration
	if m == nil || app.network == nil {
		return
	}
	want := m.candidate
	if !m.provisionable(want) {
		want = nil
	}
	if want == m.provisional {
		return
	}
	if m.provisional == nil {
		m.validatedBudget = *app.budget
	}
	tuple, budget := m.validated, m.validatedBudget
	if want != nil {
		tuple, budget = want.tuple, want.budget
	}
	*app.budget = budget
	app.network = &tuple
	c.publishPathAddress(id, tuple)
	if id == 0 {
		c.publishRemoteAddress(tuple.remote)
	}
	m.provisional = want
}
