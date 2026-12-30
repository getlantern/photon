package transport

import "github.com/getlantern/photon/internal/recovery"

// ecnCommit names a sent packet, to roll back its marking. also is the packet
// after it in the same datagram, if any: one marking covers them all.
type ecnCommit struct {
	sent   *recovery.Sent
	space  recovery.Space
	number uint64
	also   *ecnCommit
}

// reject rolls back the marking of every packet in the datagram. A handshake
// space discarded since has nothing left to roll back, which is no reason not to
// send the datagram unmarked.
func (e *ecnCommit) reject() bool {
	ok := true
	for ; e != nil; e = e.also {
		if e.space != recovery.Application && e.sent.ECNSent(e.space) == [2]uint64{} {
			continue
		}
		ok = e.sent.RejectECNMarking(e.space, e.number) && ok
	}
	return ok
}

// writeWithECNFallback retries only an atomic local rejection of ancillary
// marking. A successful or partially reported send must never be repeated.
func writeWithECNFallback(out *Outbound, write func(recovery.ECNMark) (int, error)) (int, error) {
	n, err := write(out.ECN)
	if err == nil || n != 0 || out.ECN == recovery.NotECT || !unsupportedECNError(err) || out.ecn.sent == nil {
		return n, err
	}
	if !out.ecn.reject() {
		return n, err
	}
	out.ECN = recovery.NotECT
	return write(recovery.NotECT)
}
