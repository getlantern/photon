# Normative evidence audit

This is an incremental requirement-to-code/test map, not a conformance certificate.
Reviewed incrementally against the current worktree through 2026-09-30. A row records inspected
implementation and test evidence; it does not certify unlisted requirements,
combinations, errata, security properties or independent interoperability.

## RFC 9000 section 10.3.1: indexed alternate local reset candidates (2026-09-30)

A source-owner index transforms used active tokens with keyed HMAC-SHA256 for
lookup, preserving duplicate candidates and final live tuple/constant-time token
checks. Router.Sync updates membership before endpoint output is exposed; removal
releases owner references. Bootstrap is lazy, and foreign connection state is not
read. Unit tests exercise first use, retirement, duplicates, stale hits and owner
lifetime. Omitting incremental publication fails both independent v1/v2 reset
cases that create a local target after foreign traffic has enabled the index.
Source: [RFC 9000 reset detection](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.3.1).

## RFC 9000 section 10.3: reset tokens with long headers (2026-09-30)

Receivers must recognize a valid reset token regardless of header form. Local
fallback and foreign token-hint selection now accept long-header datagrams, with
live tuple/token checks at the destination. Foreign CID routing parses long DCIDs
first, so a coalesced datagram's authenticated 1-RTT tail retains precedence over
another connection's matching reset token. Malformed long headers can still use
otherwise-unroutable token hints.

TestForeignLongHeaderResetHint, TestEndpointResetCIDCollision and
TestForeignCIDResetReturn cover malformed prefixes, local collisions, coalesced
authentication and closing-state precedence in v1/v2. Disabling long-header CID
selection fails all four coalesced authentication cases. The independent
TestStatelessResetLongHeaderCollisionIndependent combines an upstream-generated
reset token with a fixture-generated Handshake prefix and observed live CID;
all eight owner/target/version combinations retain the unrelated connection.
This tests mandatory receiver tolerance, not upstream generation of long resets.
Source: [RFC 9000 section 10.3](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.3).

## RFC 9000 section 10.3.1: foreign CID to another reset owner (2026-09-30)

The socket owner now reserves a bounded return only for a distinct, uniquely
matching reset target across local connections and foreign token hints. The first
foreign owner reports authentication/reset acceptance before fallback. An
unauthenticated packet returns with its original buffer and recorded target;
the source rechecks current identity/tuple/token eligibility before local receipt
or one final foreign handoff. The final owner rechecks its live state, including
stale published hints. Authenticated closing and invalid-key-phase input suppress
return. Runtime shutdown cancels or rejects outstanding reservations.

TestForeignCIDResetReturn covers v1/v2, both target locations, stale/replaced and
ambiguous targets, bounded queues, lifetime and buffer provenance. Independent
TestStatelessResetForeignFirstLocalTargetIndependent and
TestStatelessResetForeignFirstForeignTargetIndependent force observed-CID collisions
with upstream restart resets while original sockets are disabled. Both require the
typed reset and continued bidirectional transfer on the unrelated connection.
Removing return reservation fails all four cases. This does not establish global
reset ambiguity handling for other dispatch paths or all multipath combinations.
Source: [RFC 9000 reset detection](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.3.1).

## RFC 9000 section 10.3.1: local CID to foreign reset fallback (2026-09-30)

Source-side authentication now precedes forwarding a CID-colliding reset to a
foreign connection owner. A bounded one-hop transfer carries reset-fallback
provenance; the destination rechecks registration, tuple and token state and
retains authentication-before-reset handling. Revocation or retirement after
publication cannot authorize receipt. The independent restarted-upstream fixture
migrates the reset target onto a resident connection's socket, deliberately
collides with its observed live CID, disables the old socket and requires the
typed reset while resident traffic remains usable. Removing forwarding fails both
versions. Reverse foreign-CID-first evidence is recorded above.

Authentication progress includes closing-state decryption and authenticated
reserved-bit/key-phase violations. A next-key reserved-bit error is no longer
masked by failed earlier key attempts. The handoff fixture verifies closing and
key-phase error precedence against matching foreign reset suffixes. Separate local
protected fixtures exercise reserved-bit errors under next keys. These are not
independent-peer malformed-header tests; full closing/key-update combinations
remain an audit gap. Source: [RFC 9000 reset detection](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.3.1).

## RFC 9000 section 10.3.1: locally owned CID/reset collisions (2026-09-30)

The owned-socket endpoint now attempts reset fallback after CID-selected input
fails to authenticate, including a reserved CID rejected by fixed-peer policy.
It selects only a unique matching reset target among the other locally owned
connections, with current used-token and tuple eligibility. Successful packet
authentication suppresses fallback even if the datagram suffix matches another
connection's reset token. Source: [RFC 9000 section 10.3.1](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.3.1).

TestEndpointResetCIDCollision exercises both QUIC versions, fixed-peer/network
owners, correct authentication, damaged ciphertext, wrong peer/socket, token
retirement and fallback ambiguity. The independent restart fixture preserves an
upstream-generated reset's token while deliberately rewriting its random prefix
to a CID observed on another live connection's short-header traffic, then verifies
that only the reset target closes. The corrected fixture fails in both versions
when fallback is disabled.
Cross-owner/forwarded-packet collisions and ambiguity during the router's initial
unknown-CID reset selection are not covered by this change.

## RFC 9000 section 10.3.1: migrated stateless resets (2026-09-30)

[RFC 9000 section 10.3.1](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.3.1)
requires reset detection when packet association or decryption fails, excludes
unused/retired connection-ID tokens, and requires token comparisons that do not
leak token values. Foreign sockets now receive immutable hints containing used
active tokens and established peer tuples. First-use output publishes its token
before the foreign writer can expose the packet. Source matching uses constant-
time comparisons; it only routes. Destination processing rechecks live tokens
and bound tuples and retains authentication-before-reset handling.

TestForeignResetRouting checks eligibility and stale-hint rejection;
TestForeignFirstUseResetPublication checks submission ordering. The independent
TestStatelessResetMigratedIndependentRestart receives a real reset from a restarted
upstream v0.63.0 server after public staged migration, requiring typed errors in
context and stream APIs. Removing forwarding makes both version cases expire.
Locally initiated probes now gain tuple eligibility only after using a still-owned
peer CID with a reset token. Unfinished expired attempts are rejected at receive
time; unused, unchecked, failed, detached, retired and abandoned attempts are
excluded. The independent probing restart fixture blocks both directions on the
original socket and verifies reset errors through the alternative Transport before
switching. Normal CID routing still has precedence; suffix/CID collision dispatch,
independent preferred-address and full combined-multipath coverage remain unproven.

## RFC 9000 section 5.1.2: retired migration reservations (2026-09-30)

[RFC 9000 section 5.1.2](https://www.rfc-editor.org/rfc/rfc9000.html#section-5.1.2)
requires an endpoint to stop using connection IDs covered by an increased Retire
Prior To value and retire them. Existing peer-ID processing, candidate output
and migration commit checks reject revoked reservations. The public migration
handle now also checks reservation ownership before reporting usable proof.
This closes an API-state gap; the existing send and commit checks already
prevented the revoked CID from being used for a new committed migration.

A revoked candidate is marked failed even when unrelated spent reservations
make reliable retirement exceed queue capacity. Pending responses are cleared,
the candidate slot is retained for cleanup, and endpoint servicing retries when
capacity returns. TestMigrationHandleRejectsRetiredProof covers v1/v2 admission,
endpoint service and direct output under that pressure. Removing the new checks
and failure transitions fails all six cases. This is an owner-level state test,
not an independent encrypted NEW_CONNECTION_ID injection test or a complete
CID lifecycle audit.

## RFC 9000 sections 8.2.2 and 9.1: probing before migration (2026-09-30)

Sources: [validation responses](https://www.rfc-editor.org/rfc/rfc9000.html#section-8.2.2)
and [new-path probing](https://www.rfc-editor.org/rfc/rfc9000.html#section-9.1).
An authenticated challenge on a permitted new client tuple now reaches the
candidate response queue even without a non-probing frame. Probe proof alone
cannot authorize a server binding switch. The selection retains proof during
old-path traffic and requires a newer non-probing nomination before commit.
A packet watermark outlives validation expiry to reject replayed probe admission.

TestStagedProbeRealPeerExchange covers encrypted v1/v2 base/multipath mutual
validation, old-path data and subsequent switching. The isolated upstream
TestUpstreamStagedProbeIndependentServer covers real AddPath/Probe/Switch with
old-path stream delivery between probing and switching. Selection tests cover
expiry, replay and reordered nomination. Concurrent candidate tuples remain
limited to one per path. Newer ordinary probes can replace unselected ordinary
candidates, preventing abandoned proof from blocking future probes. Reordered
probes cannot replace newer state; nominated/preferred candidates are retained.
Independent repeated-switch and abandoned-probe cases pass in v1/v2.

Update (2026-12-06): challenges on other tuples are answered too. The slot
still validates one tuple, but up to four respond-only candidates per path
(`internal/transport/migration_responder.go`) send PATH_RESPONSE on the tuple
each challenge arrived on, within that tuple's anti-amplification credit and
on a peer CID of their own when the peer probed with a fresh one. A candidate
displaced from the slot carries on as one, and keeps the CID that carried its
responses until it expires: retiring that CID at once let the RETIRE overtake
the response on another socket, and the peer then dropped the response. A
fresh challenge keeps a responder three more PTOs; a later switch to its tuple
hands its CID to the new candidate. Held CIDs yield under pressure: a
candidate that can't reserve one evicts the oldest responder that owes
nothing and still holds one, so a peer supplying few CIDs (quic-go, in
`TestUpstreamAbandonedProbeIndependentServer`) isn't starved, and takes an
evicted CID that was never sent in the same pass. A responder is evicted only
once the packet carrying its last response is acknowledged, or a migration
PTO has passed since it was sent (that response crossed a tuple with no RTT
estimate); until then the candidate waits, woken when one may be evicted
(`TestEvictionWaitsForLastResponse`). A loss verdict doesn't count: packets
on the established tuple share the response's number space and can reorder
past it. The wait is a bound, not a guarantee: a response still in flight
after a migration PTO can be overtaken by the RETIRE, as before. A
responder whose CID the peer revokes answers on a replacement. One admitted on a
reused DCID answers on the established peer CID that was current then; once a
commit moves that CID to another address, it answers on a CID of its own
(section 9.5). Evidence: `TestReusedDCIDResponderLeavesNewCurrentCID`,
`TestReusedDCIDResponderAuthorizedAtAdmission`,
`TestIdleResponderYieldsCID`, `TestEvictionFreesUnsentCIDAtOnce`,
`TestEvictionSkipsRevokedResponder`,
`TestRevokedResponderAnswersOnReplacement`, `TestServerAnswersEveryProbedTuple`
(displacing probes and a nominated migration holding the slot),
`TestDisplacedProbeKeepsCIDUntilExpiry`, `TestResponderLastsWhilePeerProbes`,
`TestSwitchToAnsweredTupleKeepsCID`, `TestProbeResponderHooks`, and the public
`TestPublicConcurrentProbes` (three handles, which on main stalled a second in
about one run in five). At capacity, with the slot and four responders in
use, one tuple goes unanswered: the candidate a newer ordinary probe displaces
from the slot (unless that probe came from a responder's tuple, whose
promotion frees a place), or the new probe itself when a nominated or
preferred-address migration holds the slot.

Update (2026-12-06): a NEW_CONNECTION_ID whose RetirePriorTo leaves only
reserved peer CIDs (legal, though it takes a peer repeating a known sequence
with a raised RetirePriorTo) no longer fails to route the RETIREs it requires.
A reserved CID never sent becomes the established CID, its holder losing it as
on a revocation: nothing links it to another address yet. If every remaining
one was already sent to another address, using one would link that address to
the established tuple (section 9.5), so the connection closes with
NO_VIABLE_PATH and a reason naming the cause. Sending the RETIREs on a
holder's own tuple instead would keep it open; no known peer triggers this, so
that is left undone. Evidence: `TestRetirePriorToLeavingOnlyReservedIDs`,
`TestRetirePriorToLeavingOnlySentIDsBaseConn`,
`TestMigrationReservedCIDBecomesCurrentOnlyUnsent`.

## RFC 9000 section 9.3: responding to a peer's migration (2026-12-08)

Source: [RFC 9000 §9.3](https://www.rfc-editor.org/rfc/rfc9000.html#section-9.3).

**Packets from the new address are processed as they arrive.** Before, a
server held back packets on a rebinding peer's new address until it validated
and committed it, recording only the packet that completed validation. The
peer declared the rest lost: 65–93 packets across a loopback rebinding in a
2 MiB transfer. Now each authenticated packet on the nominated candidate is
recorded, acknowledged and processed on arrival, its validation frames left
to the candidate. Authentication makes it the peer's, even when a copy came
by another route; replays are duplicates. Its ACKs go to the established
tuple until commit, and later ACKs still cover it.

**Sending moves to the new address at once (2026-12-08).** §9.3 says a
recipient that permits the migration MUST send subsequent packets to the new
address while validating it, and MUST return to the last validated address if
validation fails (§9.3.2). For any move the endpoint permits, to a new port
(the NAT case) or, since 2026-12-09, a new IP, on the CID the peer already
used or a fresh one, the nominating packet now moves sending there at once
(`migration_provisional.go`):
- **Allowance:** until validation, sending is held to the new address's
  anti-amplification allowance (§9.3.1). The path's budget is that
  address's, and the candidate's challenges draw on the same allowance. An
  answer even to a short challenge lifts the limit: it proves the address,
  and the full-size challenge then needs no allowance left over from data.
- **Going back:** sending returns to the validated address when validation
  fails or a newer packet comes from it. Any packet from that address,
  including one reordered from before the rebinding, is processed there as
  ordinary traffic. The validated budget is restored.
- **Completion:** commit completes the move, keeping the PATH_RESPONSEs the
  path queued for the new address. It is judged from the last validated
  tuple, and the committing packet's CID is recorded on the new one.
- **Per-tuple state:**
  - **Responses:** a PATH_RESPONSE goes out on the tuple its challenge came in
    on (§8.2.2). Responses the path has queued when sending moves, and
    challenges from the validated tuple while sending is elsewhere, are
    answered by a responder on that tuple. Responses that responder can't
    hold, or all of them when no responder slot is free, stay on the path
    and go to its current tuple: §8.2.3 lets an answer on any path validate,
    and PATH_RESPONSE is never retransmitted.
  - **Validation:** each of the path's challenges records the tuple it went
    to, and an answer proves that tuple's budget: the validated tuple's, the
    provisional one's, or a candidate's.
  - **Budget:** a candidate that stops being provisional keeps what the path
    spent on its address.
- **Closing:** an endpoint that closes while it sends to an unvalidated
  address sends its CONNECTION_CLOSE to the validated one at once as well:
  the move may be a copied packet's, and the peer only reading. It counts as
  that address's first close; later ones answer packets from there, within
  their limits. If the first one's write is refused before another is built, a
  packet that came from there since, or the next to come, is answered at
  once. After any other refusal the interval between answers still holds,
  except once: when the new address refuses the close too, and none is known
  to have left for the validated one, it goes there at once.
- **Another IP (§9.4):** a switch that crosses to another IP, either way,
  starts the new network path's recovery afresh there and then: the
  congestion controller, RTT estimator and pacer go back to initial values,
  what was in flight is queued again, and the path's MTU search restarts,
  seeded from the address pair's known size. The commit resets recovery
  again, as §9.4 asks "on confirming" the address: what the path learned
  since the switch was of an address not yet proven. The MTU search,
  which probes only the address the path sends to, keeps what it found
  there, but forgets its probes and any black-hole confirmation probe in
  flight, which the recovery reset discarded. A black-hole fallback's
  revalidation that the switch's MTU reset interrupts restarts on the
  address sending moves to. A port-only move keeps its state, as §9.4
  allows. So a copy of the peer's packet sent from another IP costs the path
  its recovery and MTU state, at most once per hold-down (below) while the
  peer stays put. That is so even for an IP the server can't write to;
  sparing the path only then would gain little, since a copy can as well
  come from one it can.
- **Hold-down:** packets alternating between two IPs, a peer's or copies an
  attacker races in, would otherwise reset the path at every flip. After a
  switch to another IP, a candidate on yet another IP, or the same one
  nominated again, waits for validation for three PTOs, the candidate's
  lifetime. Going back to the validated address is never held. Within the
  hold this departs from §9.3's MUST, as a move did everywhere before: a
  peer that really moves twice to new IPs in quick succession waits one
  round trip, its validation, on the second.
- **`RemoteAddr`:** it follows these moves at once, so it can briefly report
  an address not yet validated. Careful resume keys its saved congestion
  state by the validated address, and saves none while sending to another
  IP, whose reset controller holds nothing of the validated address's.

**A move on a fresh CID (§9.5).** The established CID went to the old
address only, and neither address may see the other's CID. So while sending
is provisional on a fresh-CID move, the path's packets carry the CID
reserved for the new address (`sendingID`), not the established one, which
stays current: answers to challenges from the old address, its §9.3.3
probe, and every packet once sending goes back carry it. The reservation is
made when the move is nominated; once a packet carries it, it is retired
when the candidate goes, never freed for another address. Path zero's
connection CID, which the base engine's packets carry, follows the switch
both ways.

Which CID a later candidate or responder uses follows the peer's own
choice, as on any migration: one on a tuple where the peer used a CID of
ours it hadn't used on the validated tuple is fresh, and one where it
reused a CID from the validated tuple may reuse the current one, since the
peer linked them itself (§9.5). Two cases don't see the peer's CID, and
are tied to the move instead:
- **A candidate made on the provisional tuple** by the ordinary receive
  route, after the first expires or loses its CID: it is fresh, and keeps
  the CID the tuple has seen while that is still reserved.
- **A responder for the tuple sending left:** one that takes its queued
  answers, or one a challenge arriving there makes (one that notices the
  candidate's expiry, say): it answers on the CID that tuple has seen,
  taking over the departing candidate's reservation, so no spare is needed;
  once that is gone, on a spare of its own.

When the peer retires the CID sending provisionally uses, sending settles
once that packet's frames are dispatched, or before an error return: another
spare at once, or back. The packet's later frames keep their arrival tuple,
so a challenge after the NEW_CONNECTION_ID is answered where it arrived, and
the path never holds its output on an empty CID. Whether a path can carry
traffic (control, scheduling, enqueueing, keepalive, a close or an
evacuation) is judged by `usable`: a CID to send with now, or one sending
will settle on. So a provisional path keeps working when the peer retires the
established CID, and a path whose reservation was just revoked isn't counted
dead before its packet's dispatch ends. A close is never sealed with a
zero-length DCID. A later move to the tuple a fresh-CID move left, on a CID
it shares with the validated tuple, ends that tuple's separate treatment:
the peer linked them itself. A reservation is marked sent
when a packet carries it, not at the switch, so one never sent is freed
without a RETIRE. With no spare CID to reserve, the move waits for validation, as
before, until the peer supplies one. The commit hands the established CID's
retirement to the §9.3.3 probe the switch started, if it still runs. The
probe marks the CID it sends to the old address sent too, so it is never
freed for another.

Against an off-path attacker forwarding a peer's packets, the §9.3.3 probe
below draws the peer's next packet on its real path.

Evidence:
- `TestRebindingSendsBeforeValidation`: the move; the allowance shared with
  probes; its lift on an answer; going back on a newer packet or on expiry,
  whether expiry is seen by the timer, a probe or a packet; reordered packets
  from the validated address; and responses kept at commit.
- `TestProvisionalPerTupleState`: responses on their arrival tuple, queued or
  new; validation evidence; stale budgets; data with a response from the old
  tuple; and the committing packet's CID.
- `TestIPChangeSendsBeforeValidation`: a move to another IP sends there at
  once, the old path's RTT and MTU discarded at the switch, the new path's
  RTT discarded again going back, and the hold-down.
- `TestWriteFailureOnUnprovenAddress`: `close/before-probe` and
  `close/heard`, both addresses get the close; `close/refused-again`, how
  often it is tried where every write is refused.
- `TestCloseInEveryOrder`: the close reaches a silent peer in every order of
  four arrivals, sends and refusals, unless its own address refused it.
- `TestIPChangeRestartsFallbackValidation`: a black-hole fallback's
  revalidation, started while sending to another IP, restarts going back.
- `TestFreshCIDSendsBeforeValidation`: a fresh-CID move sends there at once
  on its own CID; the old address's answers and probe, and packets after
  going back, carry the established one; the new address's is retired when
  its candidate goes.
- `TestFreshCIDProvisionalCommit`: the commit hands the old CID's retirement
  to a running probe, or leaves it to the sweep once answered.
- `TestFreshCIDProvisionalPathZero`: the connection CID follows the switch.
- `TestFreshCIDTupleStaysUnlinked`: nothing to the new tuple carries the old
  tuple's CID after the candidate expires, after going back with an answer
  owed there (which goes at once, on the CID the tuple has seen), or after
  the peer retires the reservation (with or without the established CID, and
  with a challenge in the same packet), or after a challenge notices the
  candidate's expiry; no
  answer to the old tuple, challenged on the CID the peer used there, carries
  the new one; a peer returning on the new tuple's CID is sent to at once.
- `TestFreshCIDCandidateReplacementAndExpiry`: a released provisional
  reservation is retired; with no spare CID, a replacement waits.
- `TestMigrationCandidateProbeExchange`: provisional for a port or IP change,
  on the established CID or a fresh one; recovery reset at an IP-change
  switch and again at its commit; the MTU search kept through a commit
  after a provisional IP switch.
- `TestSaveCongestionState`: the snapshot key, and no snapshot while
  sending to another IP.
- Also: `TestRebindingDeclaresNoLoss` (none lost, with the old mapping
kept or gone; 65–93 before, with it kept), plus the
updated admission tests: `TestAuthenticatedMigrationCandidateAdmission`,
`TestPeerMigrationPreservesResponsesOnCommit`,
`TestMigrationCandidateProbeExchange` and `TestBoundCoalescedPostConfirmation`.

**The previously active path is challenged (§9.3.3 MUST).** In response to
an apparent migration, an endpoint MUST validate the previously active path
with PATH_CHALLENGE. That draws fresh packets from a peer whose genuine
packets an off-path attacker is copying, and a newer non-probing packet from
the old address moves the connection back through ordinary migration.

When sending first leaves the validated tuple, photon challenges it
(`migration_previous.go`). For a provisional move that is the switch, not
the commit, which neither restarts the check nor revives an answered one: otherwise a nomination that
never completes validation, renewed after each expiry, would keep sending
away without the check ever starting. For other moves it is the commit.
- **The probe:** full-size, on the CID the path used there: the one the
  committing candidate reused, or, after a fresh-CID move, the one the move
  leaves behind (below). If the committing packet rotated the path's current
  CID, the probe keeps the old one; if the peer retires it, before or after
  the commit, there is no probe.
- **Lifetime:** it retries up to three times over three PTOs. A response on
  any path, under any path ID, ends it (§8.2.3). So does a write error to the
  old address, which doesn't affect the connection: with writes queued, the
  probe waits for them to settle, as other probes do, so its error is always
  handled synchronously. A later move replaces it with a probe of the tuple
  that move left; a preferred-address move ends it.
- **Off the path's books:** the probe goes to an address the path no longer
  sends to, so it takes a detached packet number (`recovery.Sent.Detach`).
  The peer may acknowledge it, but recovery keeps no record: it is neither
  in flight nor ack-eliciting, gives no RTT sample, doesn't reset PTO
  backoff, and stays out of the packet-threshold gap, as skipped numbers do.
  Recovery remembers a detached number while any tracked packet is older,
  the only packets it can affect. It keeps at most 32 ranges, merging the
  oldest two past that, which can delay a loss verdict but not cause one.
  Acknowledged as an ACK's largest, it isn't the path's largest acknowledged
  packet, so neither threshold judges the path's packets by it.
  The window and pacer neither gate nor count it (§9.4).
  A migration's probes of a new address, and answers to the peer's probes of
  one, are kept off the books the same way. The new address's amplification
  budget limits both, and retry timers the probes. What the peer's own probes
  and moves make the path send, answers and the first challenge to each new
  address, has a limit too, across candidates: 10 at once, then 10 per round
  trip (`probePace`). A probe restarts the idle timeout as §10.1 says, but
  doesn't put off the path's keepalive. The path's window must not gate them:
  if its network has died in the middle of a transfer, that window is full of
  packets nobody will acknowledge, and the probe, or the answer to it, is the
  way out (`TestMoveFromDeadNetwork`). Nor is their loss the path's, or their
  round trip (`TestLostMigrationProbeIsNotPathLoss`,
  `TestMigrationProbeIsNotPathRTT`).
- **No batching:** a GSO batch ends before a due probe. The check uses the
  time the next packet is built at, so it can't go stale.

A move on a CID the peer hadn't used on the established tuple is probed too,
as §9.3.3 requires of any apparent migration. The probe goes to the old
tuple on the CID the path used there, which §9.5 allows, since that address
already saw it. The commit stages that CID's retirement; the probe takes
over its reservation instead, so the retirement waits until the probe ends
(`startFreshPreviousProbe`), and it sends only while it holds that
reservation. It takes no spare CID: if the committing packet's
retire_prior_to already retired the old CID, there is nothing to probe
(`fresh-cid-retired-in-commit`). Holding the old one back
delays the peer's replacement for at most the probe's lifetime, so a
migration that finds no spare CID makes the probe yield it at once
(`yieldPrevious`): a migration under way matters more than the check.

Evidence:
- `TestRebindingChallengesPreviousPath`: a fresh-CID move probed on the
  old CID, which the probe holds back from retirement and the sweep retires
  once it ends; yielding it to a migration short of CIDs; the check starting at a
  provisional switch, kept by the commit, and not restarted once answered;
  an answer while the path revalidates; probe size, CID and timer; off the
  window, flight and ledger; an ACK of it; an answer on the old tuple, on
  another path, and with a non-probing packet that moves the connection back;
  expiry; a retired CID, or one rotated by the committing packet; a write
  error; not mistaking a later packet for it; a later move replacing
  the probe.
- `TestDrainBarrierHoldsPreviousProbe`: held behind queued writes, sent once
  they settle.
- `TestBatchEndsBeforePreviousProbe`: without the check, the batch fails the
  connection ("a GSO batch's packet left its path").
- `TestDetachedPacketACK`, `TestPacketThresholdExcludesDetached`,
  `TestDetachedLargestAckedDecidesNothing`,
  `TestDetachedNumbersKeptWhileRelevant` (recovery).

Recording candidate packets on arrival leaves today's defense as it was. A
forwarded copy already raised the newest-packet mark before this change, so
the genuine copy of the same packet never cancelled anything. What does is a
newer genuine packet reaching the established tuple before its copy, and that
is unchanged (`TestAuthenticatedMigrationCandidateAdmission`: "newer
established packet failed to cancel candidate").

## RFC 9002 section 6.2.1: PTO backoff during an outage (2026-12-28)

A departure. The RFC doubles the PTO period each time one expires, with no
limit. A probe is then as far off as the outage has already lasted, so data
could take almost as long again to resume, and an outage well short of the idle
timeout could still end the connection.

While none of a confirmed connection's paths is answering, up to 20 of a path's
PTOs are held to 3 seconds, or to four base PTOs if that is longer. The period
then doubles on from where it was. An ACK starts over, and so does abandoning a
path, for those left. A path isn't answering once it has had three PTOs with no
new acknowledgment since. Handshake PTOs double as the RFC says.

A path silent for two PTOs beside one that answers, or has nothing in flight, is
less urgent: the other carries the connection. Its PTOs double up to 15 seconds,
or four base PTOs if that is longer, and stay there (`MaxBesidePTO`). That is
four small packets a minute for as long as the path is dead
(`TestPTOBesideLivePath`, `TestSilentPathProbedThroughLongOutage`).

- **Cost:** on a 50 ms path, about six more probes before a 30-second idle
  timeout, each PTO allowing one packet past the congestion window, and each of
  an outage's first three two (see below). The idle
  timeout still ends a silent connection: probes don't extend it (RFC 9000
  §10.1).
- **Congestion:** a path whose own round trip is long still backs off fourfold,
  and only probes can exceed the congestion window. New data still goes out
  while the window has room, as before.
- **Limit:** with no path answering, one that died with a full packet ledger
  (16,384 in flight) backs off as the RFC says once held probes have used half
  the ledger's probe headroom.

`TestPTOWhileCutOff` covers the gaps, the 20, slow paths and an ACK starting
over, `TestPTODoublesUnlessCutOff` the handshake, `TestPathsCutOff` which paths count, `TestCutOffArmsEveryPath` and
`TestAbandonLeavesPathsCutOff` every path following a change,
`TestHeldPTOsPerOutage`, `TestOutageEndRenewsWaitingPath` and
`TestAbandonRenewsHeldPTOs` a new outage's own 20, `TestHeldPTOsLeaveLedgerRoom`
the ledger, and `TestProbesThroughAnOutage` a whole connection's output.

## RFC 9000 section 5.1: connection ID uniqueness for a connection's life (2026-12-09)

Source: [RFC 9000 §5.1](https://www.rfc-editor.org/rfc/rfc9000.html#section-5.1).
The same connection ID MUST NOT be issued more than once on the same
connection, and IDs MUST NOT let an observer correlate them (§9.5).

Photon used to keep every CID it ever issued, on every path, to check each
new one against them, and so stopped issuing at 4,096. A connection that
migrates, opens paths or rotates CIDs often then ran out: a long-lived
mobile connection could no longer migrate.

Now photon's own CIDs come from a stream that can't repeat one
(`cid_stream.go`). Each is a keyed pseudorandom permutation of a counter:
a ten-round Feistel network on the ID's bytes (as many rounds as NIST's
FF1), with AES as its round function, under a random key per connection.
Distinct counter values give
distinct IDs, and the IDs look random to anyone without the key. Memory is
constant, however many IDs the connection issues, and staging a path's
advertisement copies a counter rather than the whole history. The key is
made on the first draw, so a connection that never issues a CID pays
nothing for it.

A connection can now issue every value of its CID length: 65,536 at two
bytes, 2^32 at a `Transport`'s default four, effectively unbounded at eight.
Over a long life, a short connection's IDs can therefore reach values other
connections on the endpoint hold. The stream skips those: the router the
connection joins gives its registry a check (`Router.cidTaken`) for IDs
another connection holds or a foreign route's prefix covers, the same tests
`Router.Sync` fails on (`TestLocalIDStreamSkipsTakenCID`,
`TestRouterCIDTaken`). One-byte IDs, photon's own random ones without a
stream, skip them too (`TestOneByteCIDsSkipTaken`). Before, the endpoint
removed and closed the issuing connection. An application generator's CIDs
aren't checked: its contract is to return unique IDs. The lifetime budget,
which bounds multipath path IDs, leaves out the remembered IDs the stream
may skip (`TestStreamLifetimeLeavesOutRemembered`), but not those other
connections hold, so a two-byte connection on a busy endpoint may advertise
a path ID it then can't give every CID; skipping many held IDs there also
costs time on the owner goroutine. Two-byte IDs remain too few to be
unlinkable however they're made.

- **Outside the stream:** the handshake's CID and a preferred address's are
  random. These few are remembered, and the stream skips an ID equal to one.
- **Sharded listeners:** the stream draws until an ID routes to the shard,
  up to as many draws as before, enough for a listener of 256 shards. IDs
  it skips are never issued.
- **Application generators:** a `ConnectionIDGenerator`'s contract is to
  return unique IDs, but photon still remembers each one and stops at 4,096,
  as before, rather than trust it further.
- **One-byte CIDs:** they have only 256 values, so every one is remembered,
  as before.

Evidence: `TestCIDStreamIsAPermutation` (all 65,536 two-byte IDs, once
each), `TestCIDStreamInvertsAtBoundaries` (every length, inverted at the
counters where bytes carry, up to 2^64), `TestCIDStreamDistinctAndKeyed`,
`TestCIDStreamAccept`, `TestCIDStreamCost`, `TestMultipathStreamCIDsDistinct`
(paths sharing one stream),
`TestLocalIDStreamOutlivesRememberedBound` (12,288 issued and retired, one
remembered), `TestLocalIDStreamSkipsRememberedCID`,
`TestConnCIDStreamChoice`, and `TestEngineCIDRotationOutlivesRememberedBound`
(4,296 rotations through a connection pair, each CID new; it fails at round
4,096 with the old cap).

## RFC 9000 section 13.1: acknowledgments of unsent packets (2026-09-29)

Source: [RFC 9000 §13.1](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.1).
Detectable ACKs of packets not sent SHOULD cause PROTOCOL_VIOLATION. ACKs apply
to the packet-number space carrying them (§12.5); optional ECN feedback does not
exempt a frame from this validation.

| Inspected invariant | Implementation | Evidence and limits |
| --- | --- | --- |
| Reject packet numbers at or beyond the next send number. | `internal/recovery/sent.go`: OnSent requires contiguous numbers apart from those Skip consumes; OnACK checks ranges and largest against each space's next value before ACK/ECN accounting. | `TestACKValidationAndCapacity`; the new protected-close matrix uses exactly nextPN, including zero when nothing has been sent. |
| Forgetting expendable packet metadata must not permit ACKs of future numbers. | Next send number outlives bounded pure-ACK timestamp storage. | `TestACKOnlyHistoryCannotExhaustRecovery` sends 10,000 packets against capacity four, accepts ACKs of sent packets and rejects packet 10,000. |
| Skip application packet numbers and reject ACKs of them, against optimistic ACKs (RFC 9000 Section 21.4). | `internal/transport/pn_skip.go` skips a 1-RTT number on the base path and each multipath path, first 3 to 514 packets in and then ever sparser, the period doubling from 256 to 128 Ki as in quic-go. The number is chosen when a packet is built and recorded only as that packet is sealed, so a packet held back consumes nothing. `Sent.Skip` keeps the latest four; OnACK rejects an ACK of any of them, and packet-threshold loss doesn't count them (an older, forgotten skip still counts toward the distance, as in quic-go). | `TestOptimisticACKFailsConnection`, `TestOptimisticPathACKFailsConnection`, `TestHeldPacketSkipsNothing`, `TestSkipSchedule`, `TestSkippedPacketACKFails`, `TestSkippedNumbersBoundedAndKept`, `TestPacketThresholdExcludesSkipped`. An ACK at or beyond the next send number is always rejected (row above); a peer acknowledging packets already sent but not yet received is caught only when its ACK covers a remembered skip, so that detection is probabilistic. The optimistic-ACK tests check the local PROTOCOL_VIOLATION, not the protected close the peer receives. |
| Reject numbers consumed by locally failed sends. | OnACK checks the rejected-number ledger before accounting. | `TestRejectMTUProbe`, `TestRejectLargePacket` include later ACK rejection and migration; this is recovery-level evidence, not part of the new protected-close matrix. |
| Send the correct protected close after detecting an invalid ACK. | `connection.go:handleAck` selects 0x0a and the ACK frame type; `error_close.go` initiates the close. | `TestUnsentACKProtectedClose`: v1/v2, Initial/Handshake/Application, both endpoint roles, ACK/ACK_ECN (24 cases). The opposite engine decrypts and processes the close, verifies remote 0x0a plus trigger 0x02/0x03, and enters draining. |

The Handshake fixture exchanges real TLS flights but withholds client Finished
to retain keys on both sides. Application cases complete TLS first. Initial
cases use Initial protection before sending packet zero. These are own-engine
packet tests, not an independent-peer oracle. They do not cover every malformed
range, stale early-data ACK, multipath/path-retirement combination or ACK of a
skipped packet number. Lower-level tests and code inspection do not replace those gaps.

## RFC 9000 sections 13.1 and 13.2.1: authentication and ACK loops (2026-09-29)

Sources: [packet processing](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.1)
and [sending ACK frames](https://www.rfc-editor.org/rfc/rfc9000.html#section-13.2.1).
Packets require successful authentication and processing before acknowledgment.
Non-ack-eliciting input must not provoke non-ack-eliciting output, even when packet
numbers have gaps. Earlier silent packets can be included in a later ACK.

`connection.go` removes protection before recording receipt. Frame parsing finds
ack-eliciting content; only that content sets ackPending. Duplicate non-eliciting
packets do not arm acknowledgment output. `NextDatagram` clears the pending flag
when emitting an ACK. Receipt bookkeeping precedes semantic frame handlers;
therefore bookkeeping alone is not proof that failed processing cannot emit ACKs.
Fatal semantic failures use the separate connection-close path.

`TestNonElicitingPacketGapsDoNotLoop` completes real TLS and tests v1/v2, both
roles, and ACK/ACK_ECN/PADDING (12 cases). It delivers packets 1000 and 2000 twice,
requiring an idle output queue and no pending ACK after each. A corrupted PING at
4000 cannot advance receive history or produce output. A valid PING at 3000 then
elicits exactly one ACK; the other endpoint's keys decrypt it and the test checks
coverage of 1000/2000/3000 but not 4000. These fixtures have no outstanding work
that would independently justify sending data.

This supplements the handshake-driven `TestEngineACKDoesNotCauseACKLoop` and
receive ECN tests. It does not establish semantic-failure atomicity, multipath
ACK scheduling, delayed-ACK policy, all range-eviction patterns, or independent
peer conformance. No production change was needed for these cases.

`TestSemanticFailureNeverEmitsACK` adds wire-output evidence for three semantic
failures after successful packet authentication and parsing: stream receive-credit
exhaustion, excess stream count, and data beyond a previously established final
size. All packets start with a valid PING; the final-size case also processes a
valid FIN before the contradictory frame. Across v1/v2 and both roles (12 cases),
the emitted protected packet must contain the expected transport close code and
offending STREAM type, no ACK or other application frames, and no pending ACK
output. The fixture decrypts and scans the entire close payload. `NextDatagram`
prioritizes closing output; closing setup clears pending ACK flags.

This proves no acknowledgment escapes for those failures despite receipt
bookkeeping preceding semantic handlers. It does not require or prove rollback
of earlier frame effects, cover every frame-error path, or establish multipath
closing behavior. Those remain separate audit work.

## RFC 9000 section 7.4.1: remembered transport state

Source: [RFC 9000 §7.4.1](https://www.rfc-editor.org/rfc/rfc9000.html#section-7.4.1).

| Requirement or policy | Inspected implementation | Evidence and limits |
| --- | --- | --- |
| Exclude connection-specific IDs, addresses, reset tokens and ACK policy from remembered state. | `internal/wire/early_transport.go`: scalar snapshot embeds `EarlyLimits`; excluded fields cannot enter this record. | `TestEarlyLimitsExcludeConnectionSpecificState`, `TestEarlyTransport`; ticket codecs separately bind version. Needs full extension inventory. |
| Remember other understood parameters for early sending. | `EarlyTransport` retains credit, idle timeout, UDP size, migration flag and partial-reset support; DATAGRAM credit is included. | Codec and ticket-state tests cover storage; extension behavior is not certified by this core schema. Multipath plus early data remains unsupported. |
| Reject early data if mandatory remembered limits cannot be supported. | `internal/handshake/tls.go`: server resume event compares `EarlyTransport.Supports`; client completion checks accepted limits and remembered partial-reset support. | `TestEarlyLimitsCreditComparison` lowers each of eight fields; `TestTLSEarlyDataPolicy` exercises real TLS acceptance/rejection. |
| Use remembered credit for early packets, then promote stream limits for established sending. | `internal/transport/early.go`: `syncClientEarly`; `connection.go`: client promotion at TLS completion; `stream_limits.go`: updates existing send streams. | `TestStreamInitialCreditPromotion`, `TestResumedStreamCreditHandshakePromotion`, and the protected partial-handshake `TestEarlyCIDLimitPromotion` cover promotion. Frame-driven credit changes still need a comprehensive audit. |
| Optional stricter rejection for idle timeout, UDP size or migration policy changes. | Values are stored; server acceptance compares mandatory limits and partial-reset support through `EarlyTransport.Supports`, not these optional fields. | This stricter policy is not implemented. It is not a mandatory-limit failure. |

Implementation-specific observations:

- A follow-up scheduler audit found `issueLocalIDs` using fresh peer CID credit
  while early write keys could still be active. It now selects the remembered
  `ActiveConnectionIDLimit` while `sendingEarly()` is true. The new
  `TestEarlyCIDLimitPromotion` failed before this fix in both versions (four IDs
  issued against remembered credit of two) and passes afterward. The strengthened fixture splits the real server TLS flight between
  EncryptedExtensions and Finished and delivers protected packets until fresh
  parameters are visible with early write keys still active. It observes actual
  0-RTT output and two peer CIDs, then delivers Finished and verifies promotion
  to four. The same fixture now exhausts remembered stream/connection credit
  and stream count while Finished is withheld, and refuses newly advertised
  DATAGRAM support. After completion it verifies new credit without resetting
  consumed bytes and delivers a DATAGRAM using the new capability. No server
  reads can mask parameter promotion with MAX_DATA/MAX_STREAM_DATA updates.
  This is an engine-pair packet test, not independent-peer evidence.

- Invalid/missing private ticket records disable early capability without requiring
  ordinary PSK resumption to fail. `TestTicketLimitRecord`,
  `TestTLSRestoresTicketLimits` and `TestTicketVersionBinding` cover malformed
  state, ownership and version binding. Read `internal/handshake/ticket_state.go`
  together with the resume/store event handling, rather than treating codec
  round trips as proof of the TLS policy.
- Accepted-limit failure is converted by `internal/transport/error_close.go` to
  the implementation's protected protocol-error close.
  `TestAcceptedEarlyLimitFailureCloses` covers that mapping. A lower-level error
  assertion alone would not establish the emitted close behavior.
- Independent peer fixtures include `interop/early_accept_test.go` and
  `interop/early_datagram_test.go`. Their prior passing results support actual
  early packet interoperability in both roles, not exhaustive parameter coverage.
  They were not rerun during this documentation audit.

Validation in this audit: wire and handshake selected race tests passed (1.209s,
1.705s). Promotion and accepted-limit close tests were run separately with exact
names and passed (1.318s). The broad selection matched no transport tests, so its successful exit
is not counted as transport coverage.

Reproduce the relevant selections from the root:

```sh
go test -race ./internal/wire ./internal/handshake -run 'TestEarly(Limits|Transport)|TestTLSEarlyDataPolicy|Test.*Ticket'
go test -race ./internal/transport -run 'TestStreamInitialCreditPromotion|TestResumedStreamCreditHandshakePromotion|TestAcceptedEarlyLimitFailureCloses'
```

## Partial reset draft 11: released receive state (2026-09-29)

Sources: [draft-ietf-quic-reliable-stream-reset-11 §§4–5.2](https://www.ietf.org/archive/id/draft-ietf-quic-reliable-stream-reset-11.txt)
and [RFC 9000 §4.5](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.5).
This review concerns the named draft, not a claim of final RFC conformance.

| Requirement or policy | Inspected implementation | Evidence and limits |
| --- | --- | --- |
| Charge final size to both flow controllers, including abandoned suffix bytes (§4). | `internal/stream/receive.go`: `resetAt` validates before committing final size; prefix completion consumes the discarded suffix. | `TestReceivePartialResetValidationAtomic`, `TestPartialResetReceiveLifecycle`, `TestPartialResetCanceledReceive`. Protected eviction test also checks total consumed credit after 1,025 releases. |
| Use the smallest reliable size; ignore a reordered increase (§5.2). | `Receive.resetAt` retains the minimum and trims buffered data; `Push` validates final size before discarding unneeded bytes. | `TestReceivePartialResetReductionAndOrdinaryReset`, lifecycle tests. Ignoring a larger reliable size must not bypass final/error consistency checks. |
| Detect changed error codes or final sizes and close with the specified error (§5.2). | Active receive state checks both; `partialResetHistory.validate` checks released streams while their records remain cached. Transport maps errors to connection transport errors with offending frame type. | `TestPartialResetReleasedValidation` uses TLS-negotiated, authenticated v1/v2 packets, both receiver roles, both reset forms, changed final/error, data beyond final and a contradictory FIN (24 cases). It verifies local closing, then delivers the protected close to the sender and checks remote code, offending frame type and draining. |
| Permit reset after FIN, including reordered arrival (§5.1). | Receive state preserves EOF already delivered to the application and validates later partial resets. | `TestReceivePartialResetFINAndWrap`; sender late full-data/FIN ACK optimization remains incomplete. |
| Keep historical metadata bounded (implementation policy). | `partial_reset_history.go` retains 1,024 FIFO entries; closed-ID ranges outlive metadata. | `TestPartialResetHistoryProtectedEviction` completes and releases 1,025 actual unidirectional streams via protected packets, in both TLS roles and v1/v2. Late contradictory frames for the evicted ID neither recreate objects nor change connection or stream-count credit; a changed code for the next retained ID still fails. No claim of lifetime contradiction detection. |

The 2026-09-29 follow-up rechecked
[draft 11 §5.2](https://datatracker.ietf.org/doc/html/draft-ietf-quic-reliable-stream-reset-11#section-5.2)
and expanded this test from server receivers only to both endpoint roles. Earlier
descriptions of both-role coverage for this particular test were overstated.
The new close checks establish peer-visible output rather than only a local error.
They use our own engine as receiver of that output, not an independent peer, and
do not inspect every other frame in the closing packet or cover multipath closing.

Sender-side follow-up: `TestPartialResetProtectedACKOrders` verifies that
authenticated ACKs traverse recovery and still preserve missing-prefix delivery
obligations. Its eight cases cover both versions, both sender roles and reset/data
ACK order, with repeated tail/reset ACKs. It decrypts emitted STREAM and reset
packets before constructing selective ACKs, then checks no release across a hole
and exact-once release after completion. This strengthens the direct-item ACK
tests; it is not independent-peer evidence. Late full-data/FIN completion without
the reset ACK remains an unimplemented optimization, not established by this test.

RFC 9000 §4.5 explicitly makes closed-stream final-size error detection optional
because retaining all final sizes can impose significant state. Draft §5.2 makes
closure mandatory when a receiver detects a contradiction, without specifying a
history retention duration. Our interpretation permits discarding old records:
known contradictions are fatal; unknown historical values are not reconstructed.
This is an implementation interpretation of the two texts, not an explicit draft
endorsement of a 1,024-entry cache. The cache bound does not prove all connection
metadata is bounded: closed-ID ranges and other resource limits require their own
audits. Bidi release, long-running adversarial sequences and combined-extension
history eviction remain separate coverage gaps.

The sender currently requires the current reset and its reliable prefix to be
acknowledged, as §5.2 specifies. It conservatively continues waiting for reset ACK
even if late ACKs of original full data plus FIN could prove an alternative
terminal state. Retired/trimmed item completion is not sufficient proof of full
FIN delivery. That alternative needs explicit retained coverage evidence before
being enabled; this audit does not claim it is implemented.

Validation: protected retained/evicted history regressions passed under the race
detector (1.535s); full stream/transport race suites passed (1.332s/40.059s),
and scoped vet passed. These are own-engine packet tests, separate from the independent
public API interoperability evidence in [partial reset status](PARTIAL_STREAM_RESET.md).

## Keepalive timing policy (2026-09-29)

[RFC 9000 §§10.1–10.1.2](https://www.rfc-editor.org/rfc/rfc9000.html#section-10.1)
permits ack-eliciting traffic to defer peer idle expiry and requires a three-PTO
minimum for the idle timeout. It does not mandate a particular keepalive period.
The additional 1.5-base-PTO keepalive floor is a compatibility policy from pinned
[quic-go v0.63.0](https://github.com/quic-go/quic-go/blob/v0.63.0/connection.go),
not an additional RFC requirement.

Single-path `keepAliveDeadline` now takes the larger of that floor and the
configured period capped at half the minimum nonzero negotiated idle timeout.
PTO includes peer ACK delay after confirmation and excludes exponential probe
backoff. The multiplier saturates instead of wrapping. Disabled keepalive remains
disabled. Existing suppression after an ack-eliciting send leaves silent-peer
probing to recovery; queue attempts do not extend idle life.

`TestKeepAlivePTOFloor` failed on the prior implementation in v1/v2: it scheduled
a 1 ms configured period where the selected RTT/variance/ACK delay required
637.5 ms. It now checks no early queue, due protected PING output, authenticated
ACK rearming, changed RTT and duration saturation. Existing tests cover silent
expiry, backpressure and surviving multipath paths. A subsequent multipath
selection audit, below, extends the floor to the chosen eligible path. Full
reference scheduling parity is not claimed.

Validation: full root race suite passed (root 7.220s, transport 40.047s), strengthened
ACK-rearming regression passed separately (1.263s), and independent keepalive plus
migration selections passed (26.348s). The independent matrix includes disabled,
1 ms and 10 s configuration, both TLS roles and v1/v2. It tests liveness/expiry;
exact PTO-derived scheduling is asserted in the deterministic engine test. Both
module vet checks passed. The entire independent interop suite was not rerun.

## Multipath connection keepalive selection (2026-09-29)

Target rechecked: datatracker still identifies
[draft-ietf-quic-multipath-21](https://datatracker.ietf.org/doc/draft-ietf-quic-multipath/).
Its [section 5.9](https://www.ietf.org/archive/id/draft-ietf-quic-multipath-21.txt)
distinguishes connection idle expiry from optional per-path keepalives. It does
not prescribe the path-selection or interval policy implemented here.

`keepAlivePath` now supplies both timer calculation and PING enqueue. It chooses
among eligible idle application paths, preferring one that answers to a silent
one, then the smallest base PTO, then the lowest path ID. Eligibility excludes abandoned paths, missing peer CIDs, local migration,
pending MTU validation, unvalidated nonzero paths and unacknowledged queued work.
The selected path's PTO provides the saturating 1.5-PTO floor. Retained slow or
abandoned paths do not raise another usable path's interval. With no eligible
path, attempts remain spaced by the configured/capped interval and enqueue
nothing; attempts never count as idle activity. Congestion and pacing gates still
apply at packet output. This does not promise immediate transmission through a
blocked congestion window, keep every path's middlebox mapping alive, or replace
recovery's probes after an ack-eliciting send.

`TestMultipathKeepAlivePTOSelection` covers both versions and either path being
faster, all listed exclusions, deterministic ties, no early queue and authenticated
output on the selected path. Normal and tie cases also pass through the actual
scheduler, checking that a slow lower-ID path cannot borrow the PING. Tests with
unrelated blocked work inspect selected-path output directly. These fixtures
construct multipath state after ordinary TLS; public negotiated keepalive tests
separately cover both roles, both versions and primary-path retirement. Neither
fixture is independent multipath-peer evidence. Full root race tests passed
(root 7.157s, transport 39.993s) and root vet passed; independent interop was
not rerun for this change.

## Stream-count blocked signaling (2026-09-29)

[RFC 9000 §§4.6, 13.3 and 19.14](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.6)
recommend signaling stream-count exhaustion and require current limits in
retransmitted blocked signals. Increasing MAX_STREAMS grants unblock opening;
nonincreasing grants have no effect. Receivers must not depend on a blocked signal
to grant further credit.

OpenStream previously returned ErrWouldBlock without producing STREAMS_BLOCKED.
It now queues one reliable notification per direction and limit, with fixed
32-byte queue charge and no stream object allocation. Queue pressure leaves the
notification retryable and does not fail the connection. Valid increases retire
older signals across queued/sent mappings; equal or lower values leave them
unchanged. Initial/accepted-early limit promotion uses the same retirement path.
Early rejection rebuilds the stream set and discards application output, including
notification state. Existing release-driven MAX_STREAMS advertisement remains
independent of incoming blocked signals.

`TestStreamsBlockedLimitLifecycle` covers both versions, roles and directions,
zero initial limits, queue pressure, duplicate application attempts, transmission,
simulated recovery loss, authenticated equal/increased/decreased MAX_STREAMS,
new stream admission and the new blocking limit. The independent
`TestStreamsBlockedUpstream` observes actual frames in the pinned peer's trace
while public synchronous opens remain blocked, then checks cancellation. These
are independent 1-RTT checks. Additional own-engine tests now exercise accepted
and rejected 0-RTT, loss of the isolated early notification, and larger limits at
accepted resumption. They verify true TLS resumption, no implicit peer stream
opening, retirement, reset of deduplication state after rejection and notification
at a new limit. The promotion case drops the old early signal so its retirement
cannot be credited to an ACK of that early packet.

A synthetic multipath fixture transmits the signal on path zero, fails that path,
and checks evacuation of the same logical item to path one. A protected
MAX_STREAMS on the survivor must retire both old sent mappings and transferred
queue mappings exactly once; a new blocking limit then queues on the survivor.
These extension checks cover both versions and stream directions. They are not
independent early/multipath peer evidence. The focused race selection passed
(1.545s), and scoped vet passed; production was unchanged. Byte-level blocked signaling implementations are mapped below; extension-specific
coverage remains incomplete. No universal flow-control
conformance claim is made.

## Stream-byte blocked signaling (2026-09-29)

[RFC 9000 §§13.3 and 19.13](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.13)
recommend STREAM_DATA_BLOCKED when stream credit prevents sending. Recovery must
use the current blocking limit and stop retransmitting obsolete blocked signals.

WriteStream now reports stream-credit exhaustion before payload allocation, with
one reliable notification per stream/limit. Nonempty writes still return
ErrWouldBlock; empty FIN remains permitted. Local queue pressure leaves signaling
retryable without closing the connection. Connection-only exhaustion and empty
non-FIN writes do not generate this stream-scoped signal. Connection-wide
DATA_BLOCKED emission is handled separately, as mapped below.

MAX_STREAM_DATA increases and accepted-handshake limit promotion retire stale
stream signals; equal/lower grants do not. FIN and ordinary/partial reset retire
pending signals so recovery cannot keep advertising a terminal sender as blocked.
Streams that never reported blocking skip the retirement scan entirely.

`TestStreamDataBlockedLifecycle` exercises both versions, roles and uni/bidi
streams, queue pressure, deduplication, transmitted notification retirement,
protected grants, reblocking and all three terminal paths. A negative regression
distinguishes connection credit, queue pressure and empty writes. Independent
`TestStreamDataBlockedUpstream` uses a one-byte peer window, a public two-byte
write with deadline, and received-frame traces to verify the stream ID and limit
in both roles and versions. Own-engine early-data and multipath retirement tests
are mapped below; independent coverage of those transitions remains open.

The added packets exposed an existing pinned-peer v2 key-update defect in the
one-byte HTTP/3 setup fixture. Peer phase tracing and a diagnostic copy changing
only the peer's v2 key-update label isolated the cause. Default v2 setup coverage
uses two bytes; the strict one-byte failure remains opt-in. See
[known failures](../interop/KNOWN_FAILURES.md#http3-one-byte-setup-window-2026-09-29).
This is a remaining interoperability gap, not a production crypto workaround.

## Connection-byte blocked signaling (2026-09-29)

[RFC 9000 §§13.3 and 19.12](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.12)
recommend DATA_BLOCKED when connection credit prevents sending. It reports the
connection limit, separately from stream-specific credit.

Nonempty writes now detect both constraints before payload allocation. Each
stream records whether it attempted a connection-blocked write; a connection
counter and notification flag deduplicate the reliable DATA_BLOCKED frame. Local
queue pressure preserves a later signaling retry. A stream's FIN or ordinary/
partial reset removes its pending interest, retaining the shared signal until
the last recorded blocked sender ends. Increasing MAX_DATA or accepted-handshake
credit retires the signal and clears recorded interest; nonincreasing grants do
not. None of these transitions returns already-used connection credit. Early
rejection rebuilds the stream set, including these fields.

`TestDataBlockedSharedLifecycle` covers both versions, roles, and uni/bidi streams,
queue pressure, duplicate/multiple waiters, transmitted notification loss,
nonincreasing/increased protected grants, three terminal paths and a new waiter
at the same limit. A separate test exhausts both credit types and grants each
independently. Independent `TestDataBlockedUpstream` observes the reported limit
in peer packet traces while public writes block after one byte, in both TLS roles
and QUIC versions. `TestDataBlockedSharedRecoveryUpstream` extends independent
coverage to two streams sharing a two-byte connection window, both TLS roles,
versions and stream directions. Public writes exhaust the grant, both streams
report deadline exhaustion, and peer traces observe DATA_BLOCKED at limit two.
Peer application reads replenish connection credit; both streams write another
byte, block again and produce a limit-four notification. Both then send FIN
without new connection credit, with exact payload and EOF checked at the peer.
The trace check allows retransmissions; it does not claim packet-level
deduplication or independent early-data/multipath loss/retirement coverage.

`TestByteBlockedEarlyGeneration` covers both byte-blocked frame types together,
v1/v2 and uni/bidi streams with real TLS resumption. Two streams exhaust both
credit types, producing two stream notifications and one shared notification.
Each notification must leave in the 0-RTT flight. Acceptance, dropped early
packets, rejection and increased handshake limits check retirement, queue charges,
shared waiter counts, deduplication and fresh blocking generations. The promotion
case drops the early packets so their ACK cannot explain stale-signal retirement;
application reads are deferred until after state checks to avoid fresh grants
masking failures.

`TestByteBlockedMultipathRetirement` uses a synthetic multipath fixture after a
real TLS handshake. It sends all three notifications on path zero, abandons that
path and requires the same logical items to transfer to path one. Protected
MAX_DATA/MAX_STREAM_DATA grants on the survivor remove old sent references and
transferred queue entries, refund exactly 96 charged bytes and permit fresh writes
and blocking notifications on the surviving path. These are own-engine lifecycle
checks, not independent multipath interoperability or a broad impairment matrix.

## Unmapped scope

The remainder of RFC 9000, RFC 9001 and RFC 9002 still needs clause-level review.
Extension-specific remembered state, v2/compatible negotiation, migration and
multipath require separate maps. Existing test volume does not substitute for
that review. See [remaining requirements](REMAINING.md) for the broader objective
and [interop exceptions](../interop/KNOWN_FAILURES.md) for excluded failures.

## RFC 9002 section 6.2.4: two probes a PTO (2026-12-30)

Section 6.2.4 lets a PTO send one or two packets, and says a sender may alternate
what it resends. Each application PTO sends two (`allowExtraProbe`), and probes
take up the data in flight in turn (`nextToProbe`). An ACK cancels a second probe
that hasn't gone. Resending only the oldest item left a request waiting behind,
for example, a NEW_CONNECTION_ID, for as long as every try at that one was lost.

These send one: a path after three PTOs in a row, as more would only add to an
outage; a silent path beside one that answers, whose data the other carries; and
a path checking its packet size again, whose challenges are few.

- **Result:** on a 60 ms link at 25% loss each way, the slowest 1% of first
  replies took at least 1.2-1.5 s after connecting over four runs, where they had
  taken 2.3-3.0 s.
- **Cost:** up to three more small packets per path in an outage, and one more
  for a PTO that was too early.
- `TestPTOProbesTakeTurns`, `TestACKCancelsExtraProbe`, `TestExtraProbe*`.

## RFC 9002 section 6.2.2: the first handshake PTO (2026-12-30)

A departure from a SHOULD. With no earlier RTT for the network, the RFC would
start a connection from a 333 ms round trip, so a first PTO of about a second. A
new connection here starts from 100 ms, a first PTO of 300 ms
(`NewHandshakeRTT`), as quic-go does. A path added to an established connection
keeps 333 ms, and so does an established connection that moves.
So do the idle timeout's floor and the closing and draining periods, until a round
trip has been measured.

At 15% loss each way, starting from a second left too few tries before the
handshake timed out. Each PTO also sends the two datagrams section 6.2.4 allows
(`addHandshakeProbe`), and handshake packets share datagrams
(`internal/transport/coalesce.go`), which leaves fewer to lose.

- **Result:** on a 60 ms link at 15% loss each way, 1,200 of 1,200 connections
  succeeded, where 1-2% had timed out before.
- **Cost:** when the round trip is over 300 ms, some handshake data is sent
  again though nothing was lost. On a clean 600 ms link a connection and a
  one-byte exchange still took no more packets than before, as sharing
  datagrams saves about as many.
- `TestEngineInitialPTO`, `TestHandshakePTO*`, `TestHandshakeOnLossyLink`.
