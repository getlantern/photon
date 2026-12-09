package transport

import (
	"bytes"
	"fmt"
	"io"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

func TestMigrationCandidateProbeExchange(t *testing.T) {
	for _, version := range []wire.Version{wire.Version1, wire.Version2} {
		for _, fresh := range []bool{false, true} {
			for _, ipChanged := range []bool{false, true} {
				t.Run(fmt.Sprintf("%x/fresh=%v/ip=%v", version, fresh, ipChanged), func(t *testing.T) {
					client, server := sendingPathPair(t, version)
					ca := netip.MustParseAddrPort("192.0.2.1:443")
					sa := netip.MustParseAddrPort("192.0.2.2:444")
					rebound := netip.MustParseAddrPort("192.0.2.1:445")
					if ipChanged {
						rebound = netip.MustParseAddrPort("192.0.2.3:445")
					}
					for _, id := range []uint64{0, 1} {
						if err := client.bindPreparedPath(id, ca, sa); err != nil {
							t.Fatal(err)
						}
						if err := server.bindPreparedPath(id, sa, ca); err != nil {
							t.Fatal(err)
						}
					}
					client.multipath.paths[1].application.validation.state = PathValidated
					client.multipath.paths[1].application.budget.Validate()
					app := server.multipath.paths[1].application
					app.validation.state = PathValidated
					server.config.allowCandidateMigration = true
					server.config.allowFreshCIDMigration = fresh
					server.config.allowIPMigration = ipChanged
					oldPeerSequence := server.multipath.paths[1].peer.current
					now := time.Unix(101, 0)
					client.queueFrameOnPath(1, wire.PingFrame{})
					established, err := client.nextPacketOnPath(1, now)
					if err != nil || established == nil {
						t.Fatal(err)
					}
					if err := server.handleBoundMultipathPacket(established, sa, ca, now); err != nil {
						t.Fatal(err)
					}
					// Drain the established ACK before testing candidate-only output.
					if _, err := server.nextPacketOnPath(1, now); err != nil {
						t.Fatal(err)
					}
					now = now.Add(time.Millisecond)
					if fresh {
						peers := client.multipath.paths[1].peer
						found := false
						for seq, peer := range peers.active {
							if seq != peers.current && !peer.used {
								peers.current = seq
								found = true
								break
							}
						}
						if !found {
							t.Fatal("missing fresh destination CID")
						}
					}
					client.queueFrameOnPath(1, wire.StreamFrame{StreamID: 0, Data: []byte("rebound"), Fin: true})
					ping, err := client.nextPacketOnPath(1, now)
					if err != nil || ping == nil {
						t.Fatal(err)
					}
					// History of the old network path, for a switch to another IP
					// to discard.
					app.sent.RTT.Update(40*time.Millisecond, 0, 0, true)
					if err := server.handleBoundMultipathPacket(ping, sa, rebound, now); err != nil {
						t.Fatal(err)
					}
					candidate := app.migration.candidate
					// A move, to a new port or IP, on the established CID or a
					// fresh one, moves sending to the new address at once, within
					// its own amplification budget (RFC 9000 §9.3).
					provisional := app.migration.provisional == candidate
					if !provisional || (provisional && (app.network.remote != rebound || app.budget.Validated())) || (!provisional && app.network.remote != ca) {
						t.Fatal("sending address before validation", provisional, app.network.remote)
					}
					// Sending provisionally left the validated address, whose
					// check starts at once (RFC 9000 §9.3.3); set it aside to see
					// the candidate's own probe blocked.
					previous := app.migration.previous
					if (previous != nil) != provisional || (provisional && previous.tuple.remote != ca) {
						t.Fatal("previous-path check", previous != nil, provisional)
					}
					// Sending to another IP is a new network path: its recovery
					// and MTU start over at the switch (RFC 9000 §9.4).
					if provisional && ipChanged && (app.sent.RTT.Sampled || app.sent.BytesInFlight != 0 || app.congestion.Window() != recovery.InitialWindow(1200)) {
						t.Fatal("IP-change switch kept old network recovery")
					}
					app.migration.previous = nil
					pn, seals, oldCredit := app.space.nextPN, server.sealed[applicationSpace], app.budget.credit
					credit := candidate.budget.credit
					candidate.budget.credit = 0
					if provisional {
						app.budget.credit = 0 // the candidate's probes draw on the path's budget
					}
					raw, _, err := server.nextMigrationProbe(1, now)
					if err != nil || raw != nil || app.space.nextPN != pn || server.sealed[applicationSpace] != seals || len(candidate.validation.probes) != 0 {
						t.Fatal("blocked probe consumed state", err)
					}
					if !provisional && app.budget.credit != oldCredit {
						t.Fatal("blocked probe changed established budget")
					}
					app.migration.previous = previous
					oldSpace, oldSent, oldCongestion := app.space, app.sent, app.congestion
					candidate.budget.credit = credit
					if provisional {
						app.budget.credit = oldCredit
					}
					app.sent.RTT.Update(25*time.Millisecond, 0, 0, true)
					// What the MTU search has found since the switch, if any.
					search, err := newMTUSearch(1452)
					if err != nil {
						t.Fatal(err)
					}
					search.confirmed, search.fixed = 1300, true
					app.mtu = &search
					// A black-hole confirmation probe in flight, which the
					// commit's recovery reset discards.
					app.mtuBlackhole.confirming, app.mtuBlackhole.probing, app.mtuBlackhole.probe = true, true, pn
					app.mtuBlackhole.floor = 0
					var short, expanded bool
					extraPackets := uint64(0)
					if fresh {
						peers := server.multipath.paths[1].peer
						if !candidate.hasPeerSequence || peers.current != oldPeerSequence || candidate.peerSequence == peers.current {
							t.Fatal("reservation changed established sending CID")
						}
						// The path's budget is the new address's now: the packet
						// draws on its allowance, which must stay unvalidated.
						if err := server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
							t.Fatal(err)
						}
						ordinary, err := server.nextPacketOnPath(1, now.Add(time.Millisecond))
						if err != nil || ordinary == nil {
							t.Fatal("ordinary output blocked by reservation", err)
						}
						// Sent to the new address provisionally, it carries the
						// candidate's CID: the established one went only to the
						// old address (§9.5).
						fresh := peers.active[candidate.peerSequence].cid
						if !bytes.Equal(ordinary[1:1+len(fresh)], fresh) || bytes.Equal(ordinary[1:1+len(peers.active[oldPeerSequence].cid)], peers.active[oldPeerSequence].cid) {
							t.Fatal("ordinary packet to the new address didn't use the candidate's CID")
						}
						extraPackets++ // Simulate its loss; retain its reliable PING.
					}
					for i := 0; i < 20 && candidate.validation.state != PathValidated; i++ {
						now = now.Add(10 * time.Millisecond)
						id, tuple, packet, err := server.nextBoundMultipathPacket(now)
						if err != nil {
							t.Fatal(err)
						}
						if packet != nil {
							if id != 1 || tuple != (pathTuple{sa, rebound}) {
								t.Fatal("probe used established tuple", id, tuple)
							}
							if fresh {
								cid := server.multipath.paths[1].peer.active[candidate.peerSequence].cid
								if !bytes.Equal(packet[1:1+len(cid)], cid) {
									t.Fatal("candidate probe used established CID")
								}
							}
							if len(packet) == 1200 {
								expanded = true
							} else {
								short = true
							}
							// Simulate a NAT translating the server's new remote tuple back to the
							// client's unchanged local socket. Packet numbers/keys remain shared.
							if err := client.handleBoundMultipathPacket(packet, ca, sa, now); err != nil {
								t.Fatal(err)
							}
						}
						response, err := client.nextPacketOnPath(1, now)
						if err != nil {
							t.Fatal(err)
						}
						if response != nil {
							if err := server.handleBoundMultipathPacket(response, sa, rebound, now); err != nil {
								t.Fatal(err)
							}
						}
					}
					if !short || !expanded || candidate.validation.state != PathValidated {
						t.Fatal("candidate did not complete address and MTU validation")
					}
					if app.space.nextPN != pn+2+extraPackets || server.sealed[applicationSpace] != seals+2+extraPackets {
						t.Fatal("probes did not share packet number/key usage domain")
					}
					if app.network.remote != rebound || !app.budget.Validated() || app.migration.candidate != nil {
						t.Fatal("validated port rebinding did not commit")
					}
					if fresh && server.multipath.paths[1].peer.current != candidate.peerSequence {
						t.Fatal("validated migration did not commit fresh CID")
					}
					// Confirming another IP resets recovery (§9.4), even after a
					// provisional switch reset it: the path may have answered
					// challenges from the old address meanwhile.
					resetAtCommit := ipChanged
					if resetAtCommit && (app.sent.RTT.Sampled || app.sent.BytesInFlight != 0 || app.congestion.Window() != recovery.InitialWindow(1200)) {
						t.Fatal("IP change retained old network recovery")
					}
					// After a provisional switch to another IP the search ran on
					// the new address alone, and the commit keeps it.
					if keep := provisional && ipChanged; (app.mtu.confirmed == 1300) != keep {
						t.Fatal("commit MTU", app.mtu.confirmed, keep)
					}
					if app.mtuBlackhole.probing || app.mtuBlackhole.confirming {
						t.Fatal("black-hole probe outlived the recovery reset")
					}
					if !resetAtCommit && !app.sent.RTT.Sampled {
						t.Fatal("port-only rebinding discarded RTT")
					}
					if app.space != oldSpace || app.sent != oldSent || app.congestion != oldCongestion {
						t.Fatal("port rebinding replaced packet/recovery history")
					}
					// The stream packet was recorded and delivered as it arrived on
					// the candidate, before admission, so the peer won't declare it
					// lost. Its unchanged ciphertext, delivered again, is a duplicate.
					if err := server.handleBoundMultipathPacket(ping, sa, rebound, now); err != nil {
						t.Fatal(err)
					}
					stream, err := server.AcceptStream(false)
					if err != nil {
						t.Fatal(err)
					}
					buffer := make([]byte, 32)
					n, err := server.ReadStream(stream, buffer)
					if err != io.EOF || string(buffer[:n]) != "rebound" {
						t.Fatal(n, err)
					}
					if !fresh && app.space.sent.len() != 0 {
						t.Fatal("challenge treated as reliably retransmitted data")
					}
				})
			}
		}
	}
}
