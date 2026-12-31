package transport

import (
	"crypto/rand"
	"errors"
	"net/netip"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// migrationCandidate is separate from the established path's addresses, credit,
// packet numbers and recovery. Remote candidates require authenticated input;
// locally initiated candidates require client policy admission. Neither alone
// authorizes address switching.
// The owner must bound the number of concurrent candidates and preserve the
// previous validated binding until migration commits or the candidate expires.
type migrationCandidate struct {
	failure            error // local probe failure, retained for the path controller
	requiresNomination bool  // Peer probing alone does not authorize rebinding.
	explicitSwitch     bool  // Probe without nominating or automatically switching the binding.
	preferred          bool  // Authenticated preferred-address destination authorization.
	sparePreferredID   bool  // Leave the preferred_address CID for a migration still to come.
	respondOnly        bool  // Answer PATH_CHALLENGEs on the tuple; never probe or commit it.
	// persistent keeps validating past the deadline, backing off, while a
	// Path.Probe waits on the candidate (migration_path_api.go), as
	// quic-go's Probe retries until its context ends.
	persistent bool
	committed  bool
	freshCID   bool
	// offerIDs asks for a probe at once, without a challenge if none is due:
	// this end issued connection IDs, which the peer may need to answer.
	offerIDs         bool
	peerSequence     uint64
	hasPeerSequence  bool
	reuseSequence    uint64 // The established peer CID a reused DCID authorized on the tuple.
	hasReuseSequence bool
	pacingAt         time.Time
	respondedAt      time.Time // When a PATH_RESPONSE last went out on the tuple,
	respondedPN      uint64    // the packet carrying it,
	responseLanded   bool      // and whether the peer acknowledged that packet.
	tuple            pathTuple
	budget           Amplification
	validation       pathValidation
	rtt              time.Duration // how long the answer to its last proven challenge took
	pending          wire.PathChallengeFrame
	responsePending  *wire.PathResponseFrame
	responseTail     pathResponseQueue
}

// repoint moves a staged candidate to a new peer address on the same local
// socket. Proof of the old tuple doesn't carry over: outstanding challenges
// and owed responses are dropped, and validation starts again. The caller
// replaces a reserved peer CID that already went to the old address.
func (c *migrationCandidate) repoint(remote netip.AddrPort, now time.Time, pto time.Duration) {
	c.tuple.remote = remote
	c.validation = pathValidation{state: PathValidating, interval: pto, expires: now.Add(3 * pto)}
	c.pending = wire.PathChallengeFrame{}
	c.responsePending = nil
	c.responseTail = pathResponseQueue{}
	c.pacingAt = time.Time{}
}

func newMigrationCandidate(tuple pathTuple, authenticatedBytes int, now time.Time, pto time.Duration) (*migrationCandidate, error) {
	if authenticatedBytes < 1 {
		return nil, errors.New("quic: invalid migration candidate credit")
	}
	c, err := newUncreditedMigrationCandidate(tuple, now, pto)
	if err != nil {
		return nil, err
	}
	if err := c.budget.Received(authenticatedBytes); err != nil {
		return nil, err
	}
	return c, nil
}

func newUncreditedMigrationCandidate(tuple pathTuple, now time.Time, pto time.Duration) (*migrationCandidate, error) {
	canonical, err := canonicalPathTuple(tuple.local, tuple.remote)
	if err != nil {
		return nil, err
	}
	if now.IsZero() || pto <= 0 || pto > time.Duration(1<<63-1)/3 {
		return nil, errors.New("quic: invalid migration candidate")
	}
	return &migrationCandidate{tuple: canonical, validation: pathValidation{state: PathValidating, interval: pto, expires: now.Add(3 * pto)}}, nil
}

// maxPersistentProbeInterval caps a persistent candidate's backoff: a
// network that comes back is noticed within half a minute.
const maxPersistentProbeInterval = 30 * time.Second

// expire applies an absolute deadline, including when amplification credit
// prevents the first probe. New input/retries must not extend that deadline,
// except for a persistent candidate, which at its deadline starts another
// round of up to three challenges at twice the interval, keeping its CID.
// Earlier challenges are dropped: a round holds three.
func (c *migrationCandidate) expire(now time.Time) bool {
	if c.persistent && c.validation.state == PathValidating && !now.Before(c.validation.expires) && c.validation.interval > 0 {
		interval := min(2*c.validation.interval, maxPersistentProbeInterval)
		c.validation = pathValidation{state: PathValidating, interval: interval, expires: now.Add(3 * interval)}
		c.pending = wire.PathChallengeFrame{}
		return false
	}
	if c.validation.state == PathValidating && !now.Before(c.validation.expires) {
		c.validation.state = PathValidationFailed
		c.validation.probes = nil
		c.validation.pending = false
		c.pending = wire.PathChallengeFrame{}
		c.responsePending = nil
		c.responseTail = pathResponseQueue{}
	}
	return c.validation.state == PathValidationFailed
}

func (c *migrationCandidate) credit(tuple pathTuple, bytes int, now time.Time) error {
	canonical, err := canonicalPathTuple(tuple.local, tuple.remote)
	if err != nil || canonical != c.tuple {
		return errPathBinding
	}
	if c.expire(now) {
		return errors.New("quic: migration candidate expired")
	}
	return c.budget.Received(bytes)
}

// challenge prepares a stable token until output commits. Merely requesting a
// frame does not consume credit or make its token eligible for PATH_RESPONSE.
func (c *migrationCandidate) challenge(now time.Time) (wire.PathChallengeFrame, bool, error) {
	v := &c.validation
	if c.expire(now) || v.state != PathValidating {
		return wire.PathChallengeFrame{}, false, nil
	}
	if v.pending {
		return c.pending, true, nil
	}
	if len(v.probes) >= 3 || (!v.next.IsZero() && now.Before(v.next)) {
		return wire.PathChallengeFrame{}, false, nil
	}
	var token [8]byte
	if _, err := rand.Read(token[:]); err != nil {
		return wire.PathChallengeFrame{}, false, err
	}
	c.pending = wire.PathChallengeFrame{Data: token}
	v.pending = true
	return c.pending, true, nil
}

// sent commits a complete candidate datagram after all packet-output gates.
// RFC 9000 requires minimum-size expansion unless amplification prevents it.
func (c *migrationCandidate) sent(frame wire.PathChallengeFrame, bytes int, now time.Time) error {
	v := &c.validation
	if c.expire(now) || v.state != PathValidating || !v.pending || frame != c.pending || bytes < 9 {
		return errors.New("quic: invalid migration probe commit")
	}
	if bytes < 1200 && c.budget.CanSend(1200) {
		return errors.New("quic: migration probe requires padding")
	}
	if err := c.budget.Sent(bytes); err != nil {
		return err
	}
	v.recordSent(frame, bytes, now)
	c.pending = wire.PathChallengeFrame{}
	return nil
}

// response is the nominated-tuple receive helper. Other authenticated arrival
// tuples use responseProof directly. An unexpanded probe proves reachability
// but requires another probe to validate 1200 bytes.
func (c *migrationCandidate) response(tuple pathTuple, frame wire.PathResponseFrame, now time.Time) bool {
	canonical, err := canonicalPathTuple(tuple.local, tuple.remote)
	if err != nil || canonical != c.tuple || c.expire(now) {
		return false
	}
	return c.responseProof(frame, now)
}

// responseProof matches an authenticated token independently of its arrival
// tuple (RFC 9000 sections 8.2.2 and 8.2.3). Validation belongs to the probe.
func (c *migrationCandidate) responseProof(frame wire.PathResponseFrame, now time.Time) bool {
	if c.expire(now) {
		return false
	}
	probe, matched := c.validation.matchProbe(frame, now)
	if !matched {
		return false
	}
	c.rtt = now.Sub(probe.sentAt)
	expanded := probe.expanded
	c.budget.Validate()
	if expanded {
		c.validation.state = PathValidated
		c.validation.probes = nil
		c.validation.pending = false
	} else {
		interval, deadline := c.validation.interval, c.validation.expires
		c.validation = pathValidation{state: PathValidating, interval: interval, expires: deadline}
	}
	c.pending = wire.PathChallengeFrame{}
	return expanded
}

// Bound local-candidate responses without replacing an unanswered token.
func (c *migrationCandidate) queueResponse(f wire.PathResponseFrame) error {
	if c.responsePending == nil {
		c.responsePending = &f
		return nil
	}
	if c.responseTail.count >= 7 {
		return ErrSendBuffer
	}
	c.responseTail.push(f)
	return nil
}
func (c *migrationCandidate) popResponse() {
	c.responsePending = nil
	if c.responseTail.count > 0 {
		f := c.responseTail.frames[0]
		c.responsePending = &f
		c.responseTail.pop()
	}
}
