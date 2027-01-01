package transport

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/stream"
)

type serverCommand struct {
	ctx    context.Context
	run    func(*ServerEndpoint) error
	notify bool
	// conn, when set, keys the command to one connection: a blocked retry waits
	// for that connection's activity only, and a notifying command wakes only
	// that connection's waiters (and unkeyed ones).
	conn  *Conn
	reply chan serverResult
	// park, when set, makes this a WaitConn command: not ready, it is parked
	// on the owner and run again on activity, not returned to its goroutine.
	park *parkedCommand
}
type serverResult struct {
	err error
}

// A buffer belongs to exactly one reader or queued datagram until the owner
// finishes HandleDatagram. Deferred packets and application data own copies.
// readBuffer holds one received datagram: a socket reader reads straight into
// a pooled one. Endpoints advertise its size as their max_udp_payload_size
// (MaxReceivedUDPPayload), so a peer sends no larger QUIC datagram; a larger
// one is truncated and dropped. This endpoint never sends more than 1452
// bytes. Once the application reads raw packets (ReadNonQUICPacket), which
// may be any size, a reader reads into its own 64 KiB array instead and
// copies what arrived into a readBuffer, or an exact allocation if larger.
type readBuffer [MaxReceivedUDPPayload]byte

// MaxReceivedUDPPayload is the largest UDP payload an endpoint accepts, and
// the max_udp_payload_size it advertises. Above a path MTU's 1500 bytes, with
// room to spare, while a reader holds 2 KiB rather than the 64 KiB a
// datagram of any size needs.
const MaxReceivedUDPPayload = 2048

var udpReadBuffers = sync.Pool{New: func() any { return new(readBuffer) }}

// owned reports whether p carries a datagram: a pooled buffer, or its own
// allocation when the datagram didn't fit one (buffer is then nil).
func (p receivedUDP) owned() bool { return p.buffer != nil || p.data != nil }

// releaseReadBuffer returns a datagram's pooled buffer, if it has one.
func releaseReadBuffer(b *readBuffer) {
	if b != nil {
		udpReadBuffers.Put(b)
	}
}

type receivedUDP struct {
	resetReturn   *resetReturnTicket // optional bounded reply to the original socket owner
	resetFallback bool               // source-owned authentication failed before reset handoff
	route         *handoffRoute      // immutable provenance for cross-owner packets
	forwarded     bool               // No CID redispatch; optional return then one final reset handoff.
	marking       ECN
	local         netip.AddrPort
	buffer        *readBuffer // nil when the datagram didn't fit one
	data          []byte
	peer          netip.AddrPort
	err           error
	tooBig        *packetTooBig // an ICMP Packet Too Big, not a datagram
}

var errOperationWouldBlock = errors.New("quic: runtime operation would block")

// UDPServer owns UDP sockets and a serialized server or dedicated client endpoint. Conn operations
// must run through Do, never concurrently on returned pointers. Callbacks must
// finish promptly and must not call back into UDPServer. This is an internal
// runtime backing the public concurrent connection/stream API.
type UDPServer struct {
	labelID            labelID // pprof_labels.go
	accepts            *acceptQueue
	shards             *serverShards // nil unless one of several owners behind a reader
	shardIndex         int
	resetHandoffs      chan receivedUDP // sharded only: datagrams to check for this shard's reset tokens
	nudgeMu            sync.Mutex
	nudged             []*Conn          // connections writers asked to drain (Nudge)
	nudgedSpare        []*Conn          // owner only: the array takeNudged swaps in for nudged, reused
	nudgeStopped       bool             // under nudgeMu: the owner has taken its last nudges
	nudge              chan struct{}    // one slot: wakes the owner for nudged and abandoned
	abandoned          []*parkedCommand // parked commands their goroutines gave up (abandon), guarded by nudgeMu
	parkStopped        bool             // the owner has stopped: abandon lists nothing, guarded by nudgeMu
	quiet              quietWatch       // owner only: connections to release spare storage of (quiet.go)
	parked             parkedSet        // owner only: WaitConn commands waiting to run again
	socketMu           sync.Mutex
	packets            *receiveQueue
	flow               flowEntry        // owner only: receive_fast_path.go
	fastDatagrams      uint64           // owner only: datagrams the fast path took
	wakes              stream.WakeBatch // owner only: defers stream reads' wakes to a burst's end
	resetReturns       *resetReturnMailbox
	returned           <-chan resetReturnResult
	handoff            *packetHandoff // receiver owner only
	forwarded          <-chan receivedUDP
	routesChanged      chan struct{}
	publicationChanged <-chan struct{}
	foreignWriter      *packetWriter
	foreignWrites      <-chan *foreignWrite
	sockets            map[netip.AddrPort]net.PacketConn
	opened             map[netip.AddrPort]openedSocket // owner only: udp_opened_sockets.go
	reviewOpened       time.Time                       // owner only: when to run closeOpened again, if set
	reviewWait         time.Duration                   // owner only: the wait reviewOpened ends
	readers            atomic.Int32
	watches            map[*Conn]connectionWatch
	socket             *net.UDPConn
	packetConn         net.PacketConn
	primaryAddress     netip.AddrPort
	// packetInfo is set when every wildcard socket reports each datagram's
	// destination, so its readers learn the concrete local address.
	packetInfo             bool
	borrowedSocket         net.PacketConn
	endpoint               *ServerEndpoint
	commands               chan serverCommand
	stop, done, readerDone chan struct{}
	once                   sync.Once
	socketsOnce            sync.Once
	nonQUIC                *nonQUICQueue
	// largeReads: raw (non-QUIC) reception is enabled, so readers take
	// datagrams of any size, not only up to MaxReceivedUDPPayload.
	largeReads atomic.Bool
	gso        map[*net.UDPConn]bool // owner only: whether each socket segments sends
	// gsoFailed holds the sockets whose segmented sends the kernel rejected,
	// so ConnectionState can report the fallback from any goroutine. Shards
	// share sockets, so they share the first shard's (gsoFailures).
	gsoFailed sync.Map // *net.UDPConn -> struct{}
	// Packet Too Big messages this reader passed on in the current second,
	// before fanning them out to every shard (deliverPacketTooBig).
	tooBigMu     sync.Mutex
	tooBigWindow time.Time
	tooBigCount  int
	// writers write queued batches, one per socket (send_writer.go);
	// writersMu guards the list, which Close reads to flush them.
	writersMu    sync.Mutex
	writers      []*socketWriter
	writerNotify chan struct{} // one slot: a writer posted completions
	settled      []writeCompletion
}

// NewUDPServer transfers exclusive ownership of socket and endpoint to the
// runtime. Close closes both and waits for its two goroutines to terminate.
func NewUDPServer(socket *net.UDPConn, endpoint *ServerEndpoint) (*UDPServer, error) {
	return newMultiUDPServer([]*net.UDPConn{socket}, endpoint)
}

// NewUDPServerWithSockets transfers all supplied sockets to one serialized owner.
// On error, socket ownership remains with the caller.
func NewUDPServerWithSockets(sockets []*net.UDPConn, endpoint *ServerEndpoint) (*UDPServer, error) {
	return newMultiUDPServer(sockets, endpoint)
}

// NewUDPServerBorrowed exclusively uses a caller-owned UDP socket until Close or
// Done. The caller must not read from it or manage its deadlines in that period.
// Shutdown interrupts I/O, joins all readers and clears deadlines without closing
// the borrowed socket. Additional sockets opened by this runtime remain owned.
// Constructor failure leaves the endpoint and socket with the caller.
func NewUDPServerBorrowed(socket *net.UDPConn, endpoint *ServerEndpoint) (*UDPServer, error) {
	return newUDPServerWithOwnership([]*net.UDPConn{socket}, endpoint, true)
}

// newMultiUDPServer transfers a fixed socket set to one owner goroutine, with
// one reader per socket. A shared endpoint router reserves CIDs across the whole
// set. Constructor failure leaves ownership with the caller; Close joins all
// readers. Failed sockets retire their paths; surviving socket paths can continue.
func newMultiUDPServer(sockets []*net.UDPConn, endpoint *ServerEndpoint) (*UDPServer, error) {
	return newUDPServerWithOwnership(sockets, endpoint, false)
}

func newUDPServerWithOwnership(sockets []*net.UDPConn, endpoint *ServerEndpoint, borrowed bool) (*UDPServer, error) {
	conns := make([]net.PacketConn, len(sockets))
	for i, socket := range sockets {
		conns[i] = socket
	}
	return newPacketServerWithOwnership(conns, endpoint, borrowed)
}

// NewPacketServerBorrowed exclusively uses a caller-owned packet connection.
// ReadFrom addresses must represent UDP IP/port pairs. Without ancillary socket
// capabilities, ECN and kernel-dependent MTU probing are disabled. Shutdown follows
// NewUDPServerBorrowed's deadline and ownership contract.
func NewPacketServerBorrowed(socket net.PacketConn, endpoint *ServerEndpoint) (*UDPServer, error) {
	return newPacketServerWithOwnership([]net.PacketConn{socket}, endpoint, true)
}

func newPacketServerWithOwnership(sockets []net.PacketConn, endpoint *ServerEndpoint, borrowed bool) (*UDPServer, error) {
	s, err := buildPacketServer(sockets, endpoint, borrowed)
	if err != nil {
		return nil, err
	}
	s.start()
	return s, nil
}

// buildPacketServer validates and prepares a runtime without starting its
// goroutines, so sharded owners can be linked before any of them runs.
func buildPacketServer(sockets []net.PacketConn, endpoint *ServerEndpoint, borrowed bool) (_ *UDPServer, err error) {
	// A start that fails after configuring sockets hands them back as they
	// were: no reader will run to do it.
	var configured []*net.UDPConn
	defer func() {
		if err != nil {
			for _, udp := range configured {
				disableUDPErrorQueue(udp)
			}
		}
	}()
	if len(sockets) == 0 || len(sockets) > 64 {
		return nil, errors.New("quic: invalid socket count")
	}
	socket := sockets[0]
	if nilPacketConn(socket) || endpoint == nil || endpoint.closed {
		return nil, errors.New("quic: invalid UDP server")
	}
	capable := endpoint.config.EnableMultipath || endpoint.config.multipathCapacity > 0
	// A borrowed socket can gain clients/listeners after startup. Prepare its
	// concrete address owner now, before any connection activates paths.
	migration := endpoint.config.EnableMigration || borrowed
	for _, c := range endpoint.conns {
		capable = capable || c.config.multipathCapacity > 0
		migration = migration || c.config.EnableMigration
	}
	socketMap := make(map[netip.AddrPort]net.PacketConn)
	allOOB := true
	var addresses []netip.AddrPort
	for _, sock := range sockets {
		if nilPacketConn(sock) {
			return nil, errors.New("quic: nil socket")
		}
		addr, err := packetAddrPort(sock.LocalAddr())
		if err != nil {
			return nil, err
		}
		_, capable := sock.(OOBCapablePacketConn)
		allOOB = allOOB && capable
		if socketMap[addr] != nil {
			return nil, errors.New("quic: duplicate socket")
		}
		socketMap[addr] = sock
		addresses = append(addresses, addr)
	}
	if len(sockets) > 1 && !capable && !migration {
		return nil, errors.New("quic: multiple sockets require address-aware owner")
	}
	packetInfo, wildcard := udpSupportsPacketInfo && allOOB, false
	for i, sock := range sockets {
		// Any socket can take larger buffers; fragmentation and ECN need
		// ancillary I/O.
		configureSocketBuffers(sock)
		if udp, ok := sock.(OOBCapablePacketConn); ok {
			if err := configureUDPSocket(udp); err != nil {
				return nil, err
			}
			if native, ok := udp.(*net.UDPConn); ok {
				configured = append(configured, native)
			}
			configureReceiveECN(udp)
			if addresses[i].Addr().IsUnspecified() {
				wildcard = true
				v6Only, err := configureReceivePacketInfo(udp)
				packetInfo = packetInfo && err == nil
				if v6Only && addresses[i].Addr().Is6() {
					if endpoint.v6Only == nil {
						endpoint.v6Only = make(map[netip.AddrPort]bool)
					}
					endpoint.v6Only[canonicalPeer(addresses[i])] = true
					endpoint.socketsVersion++
				}
			}
		}
	}
	packetInfo = packetInfo && wildcard
	endpoint.packetInfo = packetInfo
	if capable || (migration && (packetInfo || !addresses[0].Addr().IsUnspecified())) {
		if err := endpoint.bindNetworkOwner(addresses...); err != nil {
			return nil, err
		}
	}
	// Learned addresses need the address-aware registry to route replies:
	// without it, output names e.local, the wildcard itself.
	if endpoint.networks == nil {
		packetInfo, endpoint.packetInfo, endpoint.v6Only = false, false, nil
		endpoint.socketsVersion++
	}
	if len(endpoint.config.PreferredAddresses) > 0 && !endpoint.config.preferredSocketsReady {
		return nil, errors.New("quic: preferred addresses require concrete registered sockets")
	}
	endpoint.config.enablePathMTUDiscovery = endpoint.networks != nil && udpSupportsMTUDiscovery && allOOB
	// A dialled connection's endpoint learns its socket here, before the
	// loop runs and anything is sent: its connection_started comes first.
	local := endpoint.local
	if !local.IsValid() {
		local = canonicalPeer(addresses[0])
	}
	endpoint.socketAttached = true
	for _, c := range endpoint.conns {
		c.recordStarted(local, endpoint.router.entries[c].peer)
	}
	endpoint.config.enableECN = udpSupportsECN && allOOB
	for _, c := range endpoint.conns {
		c.config.enablePathMTUDiscovery = endpoint.config.enablePathMTUDiscovery
		c.config.enableECN = endpoint.config.enableECN
	}
	s := &UDPServer{accepts: endpoint.acceptQueue(), sockets: socketMap, packetConn: socket, primaryAddress: addresses[0], packetInfo: packetInfo, endpoint: endpoint, commands: make(chan serverCommand), stop: make(chan struct{}), done: make(chan struct{}), readerDone: make(chan struct{})}
	s.socket, _ = socket.(*net.UDPConn)
	if borrowed {
		s.borrowedSocket = socket
	}
	endpoint.config.wakes = &s.wakes
	for _, c := range endpoint.conns {
		c.installWakeBatch(endpoint.config.wakes)
	}
	s.watches = make(map[*Conn]connectionWatch)
	s.endpoint.onTerminal = func(c *Conn, err error) {
		if watch, ok := s.watches[c]; ok {
			watch.cancel(err)
			delete(s.watches, c)
		}
	}
	// A dialed connection's own socket, which never serves a listener, takes
	// a shorter queue: each entry holds a datagram's metadata (144 bytes)
	// whether it is used or not, and the kernel's receive buffer absorbs
	// what the queue doesn't. A borrowed socket (Transport) can gain a
	// listener later, so it keeps the long queue.
	depth := 1024
	if endpoint.clientOnly && !borrowed {
		depth = 256
	}
	s.packets = newReceiveQueue(depth)
	s.nudge = make(chan struct{}, 1)
	s.readers.Store(int32(len(sockets)))
	endpoint.runtime = s
	return s, nil
}

// start launches the socket readers and the owner goroutine.
func (s *UDPServer) start() {
	s.labelID = newLabelID()
	for local, sock := range s.sockets {
		go s.readSocket(sock, local, s.packets)
	}
	go s.run(s.packets)
}

// maxReceiveBurst bounds how many waiting datagrams the owner handles before
// its next send pass, so input cannot starve output or commands: at about
// 4 µs each on the owner, about 0.25 ms. Each turn of the owner loop pays
// for its select, deadline and timer once, so a larger burst spreads that
// over more datagrams (and one ACK covers the burst, RFC 9000 section
// 13.2.2). On the Linux droplet (2026-12-19), with the early ends below,
// against 16: Bulk +3.3% and 100 connections +4.2%, CPU per byte -5.9% and
// -6.3%; RPC, handshake and the 1 MiB stream echo flat or better (the echo
// had made 64 look worse in November, before the receive diets). 128 and
// 256 gained no more.
//
// A burst ends early where waiting would cost: after a datagram whose ACK is
// urgent (an application packet out of order or CE-marked), and at cappedBurst
// for a connection still acknowledging every second packet, and for one
// delivering DATAGRAM frames or raw packets. A long header (Initial or
// Handshake, far costlier than 4 µs) uses longHeaderWeight units of
// maxReceiveBurst, but one datagram of a cappedBurst.
// Readers of a burst's streams wake at its end, as before: about 0.25 ms of
// processing for 64 established packets at the measured rate, not counting
// time spent queued.
const maxReceiveBurst = 64

// longHeaderWeight is what a long-header datagram counts for against the
// burst: at most 16 of them, the old bound, in one burst.
const longHeaderWeight = 4

// burstWeight is what a datagram counts for against the receive burst.
func burstWeight(long bool) int {
	if long {
		return longHeaderWeight
	}
	return 1
}

func (s *UDPServer) Addr() net.Addr { return s.packetConn.LocalAddr() }
func (s *UDPServer) Close() error {
	// Stopping closes the sockets at once. First send the owner a no-op: each
	// loop iteration runs a send pass of up to 64 datagrams before it takes a
	// command, so by the no-op's reply a pass has run since every earlier
	// command. What they queued, such as the CONNECTION_CLOSE of a connection
	// closed just before, then leaves before its socket does, unless a backlog
	// beyond one pass is ahead of it. The no-op wakes no waiters, and an owner
	// stuck elsewhere is not waited for beyond a moment: Close must not hang.
	flush, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	for _, shard := range s.group() {
		_, _ = shard.invoke(flush, func(*ServerEndpoint) error { return nil }, false)
	}
	cancel()
	// The writers send what they hold before the sockets close, within one
	// budget for the whole group, however many shards it has. A connection
	// whose close packet waited on a full writer is built only once the
	// writer has room: so after the first flush each owner runs another
	// send pass (a no-op command again), and what it queues is flushed too,
	// all within the same budget.
	flushBy := time.Now().Add(writerFlush)
	for _, shard := range s.group() {
		shard.flushWriters(flushBy)
	}
	again, cancelAgain := context.WithDeadline(context.Background(), flushBy)
	for _, shard := range s.group() {
		if shard.hasWriters() {
			_, _ = shard.invoke(again, func(*ServerEndpoint) error { return nil }, false)
			shard.flushWriters(flushBy)
		}
	}
	cancelAgain()
	s.stopRuntime()
	for _, shard := range s.group() {
		<-shard.done
	}
	<-s.readerDone
	return nil
}
func (s *UDPServer) readSocket(socket net.PacketConn, local netip.AddrPort, packets *receiveQueue) {
	labelGoroutine("reader", s.labelID)
	defer func() {
		s.socketMu.Lock()
		defer s.socketMu.Unlock()
		if s.readers.Add(-1) == 0 {
			close(s.readerDone)
		}
	}()
	var oob [128]byte
	var scratch *[65535]byte // for raw reception only (largeReads)
	udp, _ := socket.(*net.UDPConn)
	controlSocket, _ := socket.(OOBCapablePacketConn)
	if udp != nil {
		registerUDPErrorSink(udp, func(notice packetTooBig) { s.deliverPacketTooBig(local, notice) })
		// A socket outlives its reader only if the application passed it
		// in; give it back without the error queue, and empty.
		defer disableUDPErrorQueue(udp)
		defer unregisterUDPErrorSink(udp)
	}
	// On Linux a UDP socket reads with recvmmsg, several datagrams per call
	// (docs/LINUX_IO.md, phase A); elsewhere batch is nil.
	batch := newBatchReader(udp)
	// Compared as UDP sockets: an application's own PacketConn type may not be
	// comparable.
	if lent, _ := s.borrowedSocket.(*net.UDPConn); udp != lent {
		batch.enableGRO()
	}
	defer batch.release()
	learn := s.packetInfo && local.Addr().IsUnspecified()
	for {
		var buffer []byte
		var pooled *readBuffer
		var control []byte
		var n, oobn, flags int
		var peer netip.AddrPort
		var err error
		// Datagrams a batch has already read are handed out even after raw
		// reception switches reads to the scratch array, or they'd be lost.
		// With UDP_GRO on it reads the raw ones too: only it can split them.
		batched := batch != nil && (batch.pending() || batch.merges() || !s.largeReads.Load())
		if batched {
			pooled, n, control, flags, peer, err = batch.read()
			if errors.Is(err, errBatchUnsupported) {
				batch.release()
				batch = nil
				continue
			}
			if pooled != nil {
				buffer = pooled[:]
			} else if err == nil {
				// Too large for a pooled buffer: only raw reception takes it.
				if !s.largeReads.Load() {
					continue
				}
				buffer = batch.oversized()
			}
		} else if s.largeReads.Load() {
			if scratch == nil {
				scratch = new([65535]byte)
			}
			buffer = scratch[:]
		} else {
			pooled = udpReadBuffers.Get().(*readBuffer)
			buffer = pooled[:]
		}
		if batched {
			// Read by the batch reader above.
		} else if udp != nil {
			n, oobn, flags, peer, err = udp.ReadMsgUDPAddrPort(buffer[:], oob[:])
			control = oob[:oobn]
		} else {
			var address net.Addr
			if controlSocket != nil {
				var udpAddress *net.UDPAddr
				n, oobn, flags, udpAddress, err = controlSocket.ReadMsgUDP(buffer[:], oob[:])
				address = udpAddress
				control = oob[:max(0, min(oobn, len(oob)))]
			} else {
				n, address, err = socket.ReadFrom(buffer[:])
			}
			if err == nil {
				if n < 0 || n > len(buffer) || oobn < 0 || oobn > len(oob) {
					err = errors.New("quic: invalid PacketConn read length")
				} else {
					var addressErr error
					peer, addressErr = packetAddrPort(address)
					if addressErr != nil {
						releaseReadBuffer(pooled)
						continue
					}
				}
			}
		}
		if udp != nil && icmpReadError(udp, err) {
			releaseReadBuffer(pooled)
			continue
		}
		// A datagram larger than the buffer is dropped, not a socket failure:
		// an unauthenticated peer must not be able to end the reader.
		if err != nil && udpReadTruncated(err) {
			releaseReadBuffer(pooled)
			continue
		}
		// Some platforms return negative lengths when the socket is closed.
		if err != nil {
			n, flags, control = 0, 0, nil
		}
		if udpPayloadTruncated(flags) {
			n = 0
		}
		marking := receivedECN(control, flags)
		to := local
		if learn {
			// A wildcard socket's datagram is bound to the address it reached.
			// One without packet info keeps the wildcard, which no path accepts.
			if src, ok := receivedPacketSource(control); ok {
				to = netip.AddrPortFrom(src.addr, local.Port())
			}
		}
		owned, data := pooled, buffer[:n]
		if pooled == nil {
			// Raw reception: copy out of the reader's own array.
			if n <= len(readBuffer{}) {
				owned = udpReadBuffers.Get().(*readBuffer)
				data = owned[:copy(owned[:], buffer[:n])]
			} else {
				data = append([]byte(nil), buffer[:n]...)
			}
		}
		received := receivedUDP{marking: marking, local: to, buffer: owned, data: data, peer: peer, err: err}
		target, targetDone := packets, s.done
		if s.shards != nil && err == nil {
			if shard := s.shards.owner(data); shard != s {
				target, targetDone = shard.packets, shard.done
			}
		}
		// A full queue blocks the reader until the owner has drained half
		// of it. Stopping is still seen here, or by the read the socket's
		// close interrupts.
		switch s.deliver(target, received, targetDone) {
		case deliverStopped:
			releaseReadBuffer(owned)
			return
		case deliverDropped:
			releaseReadBuffer(owned) // A stopped shard drops what it would have owned.
			continue
		}
		if err != nil {
			return
		}
	}
}

// icmpReadError reports whether a read failed with an error ICMP left on
// the socket about some earlier datagram, after taking the queue's
// messages: a receive never fails with an ICMP errno itself
// (udp_errqueue_linux.go), so the reader reads on. The failed read cleared
// the error, so only fresh ICMP fails the next one and this can't spin.
// Whatever is queued, the error is ICMP's: with a full receive buffer the
// kernel leaves it on the socket without queueing the message.
func icmpReadError(udp *net.UDPConn, err error) bool {
	if !deferredSocketError(err) {
		return false
	}
	drainUDPErrorQueue(udp)
	return true
}

type deliverResult int

const (
	delivered deliverResult = iota
	deliverStopped
	deliverDropped
)

// deliver queues received on target, waiting while it is full.
func (s *UDPServer) deliver(target *receiveQueue, received receivedUDP, targetDone <-chan struct{}) deliverResult {
	for {
		ok, space := target.push(received)
		if ok {
			return delivered
		}
		select {
		case <-space:
		case <-s.stop:
			return deliverStopped
		case <-s.done:
			return deliverStopped
		case <-targetDone:
			return deliverDropped
		}
	}
}

func (s *UDPServer) run(packets *receiveQueue) {
	labelGoroutine("owner", s.labelID)
	defer close(s.done)
	defer func() {
		if s.resetReturns != nil {
			s.resetReturns.close()
		}
		if s.foreignWriter != nil {
			s.foreignWriter.close()
		}
		for route := range s.endpoint.router.forwardRegistrations {
			s.endpoint.router.removeForwardRoute(route)
		}
		if s.handoff != nil {
			s.handoff.close()
		}
		// An orderly end sends what the writers hold, CONNECTION_CLOSE
		// packets among it, before the sockets go.
		s.flushWriters(time.Now().Add(writerFlush))
		s.stopRuntime()
		s.stopWriters()
		<-s.readerDone
		// No producers remain; release buffers queued before shutdown.
		for packet, ok := s.packets.pop(); ok; packet, ok = s.packets.pop() {
			releaseReadBuffer(packet.buffer)
		}
		for len(s.resetHandoffs) > 0 {
			packet := <-s.resetHandoffs
			releaseReadBuffer(packet.buffer)
		}
		s.nonQUIC = nil
		if s.borrowedSocket != nil {
			_ = s.borrowedSocket.SetDeadline(time.Time{})
		}
	}()
	// drains holds connections whose staged writes the owner should move into
	// the engine before its next send pass.
	var drains drainQueue
	// Deferred before endpoint.Close, so it runs after: connections removed as
	// the loop exits, or by the teardown itself, get their last drain, which
	// releases what they staged and wakes their writers.
	defer func() {
		// Nothing listed after this would be taken: refuse it, so a late
		// nudge can't keep its connection reachable from a stopped owner.
		s.nudgeMu.Lock()
		s.nudgeStopped = true
		s.nudgeMu.Unlock()
		s.takeNudged(&drains)
		for drains.runDrains(func(*Conn) {}) {
		}
	}()
	defer func() {
		s.endpoint.Close()
		s.opened = nil // it names connections
	}()
	lifetime, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Blocked WaitConn operations stay on this goroutine as parked commands
	// (parked_commands.go) and run again when activity might let them
	// progress; each replies once, when it completes, so its goroutine wakes
	// once. Parking and re-running both happen here, so activity can't race
	// parking.
	//
	// Unkeyed commands (dials, migrations, and waits whose connection has
	// ended) run again on any activity. A command keyed to a connection
	// (stream, datagram and handshake waits) runs again only when the
	// connection had activity: a datagram it processed or sent, a due timer,
	// or a command keyed to it. Events this loop can't attribute to one
	// connection re-run everything.
	parked := &s.parked
	dirty := make(map[*Conn]struct{})
	// Runs before done closes, so waiters released by done find it cleared.
	// Connections the owner marked dirty without a signal to clear them (the
	// last socket failing removes them as it exits) go too: the endpoint's
	// onRemove captures dirty. The endpoint's own Close runs after this, and
	// with nothing parked its removals mark nothing.
	defer func() {
		s.stopParking()
		clear(dirty)
	}()
	// activity records a change unkeyed commands might care about since the
	// last signal, so a datagram that changed nothing re-runs nothing.
	wakeAll, activity := false, false
	// replied records that a parked command completed since it was cleared:
	// its goroutine is ready (see the receive burst below).
	replied := false
	// unkeyedDone records the same of an unkeyed command (see the send pass).
	unkeyedDone := false
	touchKeyed := func(c *Conn) {
		if c != nil {
			s.quiet.active(c)
			if parked.has(c) {
				dirty[c] = struct{}{}
			}
			// Activity can free what parked staged writes wait for (credit,
			// queue room), more ways than a list of events would cover.
			if c.drainParked {
				drains.add(c)
			}
		}
	}
	touch := func(c *Conn) {
		activity = true
		touchKeyed(c)
	}
	// attempt runs a WaitConn command and settles it: completed, it replies;
	// not ready, it stays parked unless its goroutine gave up meanwhile. A
	// completion is activity for the command's connection, as before.
	attempt := func(pc *parkedCommand) {
		err := pc.ctx.Err()
		ran := err == nil
		if ran {
			pc.conn.runPrepare()
			err = pc.run(s.endpoint)
		}
		if errors.Is(err, errOperationWouldBlock) {
			if pc.state.CompareAndSwap(parkRunning, parkParked) {
				parked.add(pc)
				return
			}
			pc.state.Store(parkAbandoned)
			pc.reply <- serverResult{err: errParkCancelled}
			return
		}
		// Only a command that ran can have changed anything.
		if ran {
			if pc.conn != nil {
				touch(pc.conn)
			} else {
				wakeAll = true
				unkeyedDone = true
			}
		}
		pc.state.Store(parkDone)
		replied = true
		pc.reply <- serverResult{err: err}
	}
	// signal re-runs the parked commands the recorded activity concerns, until
	// the completions it causes concern no more.
	signal := func() {
		for {
			var due *parkedCommand
			if wakeAll {
				due = parked.takeAll()
				clear(dirty)
				wakeAll = false
			} else {
				if activity {
					due = parked.takeUnkeyed()
				}
				for c := range dirty {
					due = join(parked.take(c), due)
					delete(dirty, c)
				}
			}
			activity = false
			if due == nil {
				return
			}
			for pc := due; pc != nil; {
				next := pc.next
				pc.next = nil
				// One its goroutine abandoned is dropped unrun.
				if pc.state.CompareAndSwap(parkParked, parkRunning) {
					attempt(pc)
				}
				pc = next
			}
		}
	}
	broadcast := func() { wakeAll = true; signal() }
	// A removed connection's parked commands must see its end, whatever
	// removed it. During teardown they don't run: their goroutines see done.
	s.endpoint.onRemove = func(c *Conn) {
		s.quiet.remove(c)
		s.forgetFlow(c)
		s.endpoint.socketsLeft = true
		if parked.has(c) {
			dirty[c] = struct{}{}
		}
		// One last drain lets the connection discard what is still staged
		// and wake its writers: nothing else will drain it again.
		drains.add(c)
	}
	// The writer's notice comes before the send pass that settles the write,
	// so a wait for it must run again after that pass, even if the pass had
	// nothing to send.
	s.endpoint.onForeignWrite = touch
	var outbound Outbound
	var baseStorage outboundBaseLarge
	// Typical MTU packets reuse this storage; larger packets allocate in SealInto.
	var packetStorage [2048]byte
	defer clear(packetStorage[:])
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	var armed time.Time // the deadline timer is set for; zero when stopped or fired
	// An enlarged receive queue shrinks once traffic falls away. While
	// datagrams flow, each burst checks it; when the owner would otherwise
	// wait, a timer here does, since no connection's timer may come back.
	var shrinkTimer *time.Timer
	enlarged, shrinkArmed := false, false
	defer timer.Stop()
	for {
		if s.endpoint.closed || (s.endpoint.closeWhenIdle && len(s.endpoint.conns) == 0) {
			return
		}
		s.takeNudged(&drains)
		s.settleWrites(touch)
		if abandoned := s.takeAbandoned(); len(abandoned) != 0 {
			parked.prune(abandoned)
		}
		drainMore := drains.runDrains(touch)
		// Bound each send batch so a busy connection cannot starve commands/input.
		more := drainMore
		for i := 0; i < 64; i++ {
			out, err := s.endpoint.nextDatagramInto(time.Now(), &outbound, packetStorage[:], &baseStorage)
			if err != nil {
				if i == 63 {
					more = true
				}
				broadcast()
				continue
			} // Failed connections are removed by endpoint.
			if out == nil {
				break
			}
			// Sending can free send-buffer space a writer waits for, and can
			// make an unkeyed wait ready too (OpenPath waits for its path's
			// connection-ID advertisement to be sent).
			touch(out.Conn)
			// The bound counts datagrams, so a batch takes its share of it.
			if n, failed := s.sendBatch(out, 64-i, packetStorage[:], time.Now()); n > 0 {
				if failed {
					broadcast()
				}
				i += n - 1
			} else if s.queueSingle(out) || s.queueACK(out) {
				// Queued behind its connection's earlier writes.
			} else if _, err := s.writeOutbound(out); err != nil {
				s.endpoint.HandleWriteError(out, err, time.Now())
				broadcast()
			}
			outbound = Outbound{} // Release packet/connection references before waiting.
			baseStorage = outboundBaseLarge{}
			if i >= 63 {
				more = true
			}
		}
		// The send pass can re-queue a parked drain (sending frees queue
		// room): go round again for it now rather than at the next wake.
		if len(drains.order) != 0 {
			more = true
		}
		if len(dirty) != 0 || activity {
			unkeyedDone = false
			signal()
			// An unkeyed command that completed only now may have left
			// something to send, as Path.Switch frees a whole window on the
			// new path, and the send pass is over: go round again for it too.
			if unkeyedDone {
				more = true
			}
		}
		// After all in this turn that can remove or move a connection: the
		// loop may now wait for good.
		if moved := s.endpoint.movedFrom; len(moved) > 0 {
			s.endpoint.movedFrom = nil
			for _, m := range moved {
				// An endpoint that takes more connections keeps the sockets it
				// was given, which are where they come in.
				if s.endpoint.closeWhenIdle {
					s.leaveSocket(s.endpoint, m.from, m.conn, m.path)
				}
			}
			s.endpoint.socketsLeft = true
		}
		if s.endpoint.socketsLeft {
			s.endpoint.socketsLeft = false
			s.closeOpened(s.endpoint)
		} else if !s.reviewOpened.IsZero() && !time.Now().Before(s.reviewOpened) {
			s.reviewSockets(s.endpoint, min(2*s.reviewWait, maxOpenedReview))
		}
		if s.endpoint.closeWhenIdle && len(s.endpoint.conns) == 0 {
			return
		}
		var wake, shrink <-chan time.Time
		if enlarged {
			if shrinkTimer == nil {
				shrinkTimer = time.NewTimer(packets.shrinkInterval())
			} else if !shrinkArmed {
				shrinkTimer.Reset(packets.shrinkInterval())
			}
			shrinkArmed = true
			shrink = shrinkTimer.C
		}
		deadline := s.endpoint.Deadline()
		if at := s.reviewOpened; !at.IsZero() && (deadline.IsZero() || at.Before(deadline)) {
			deadline = at
		}
		if at := s.quiet.deadline(); !at.IsZero() && (deadline.IsZero() || at.Before(deadline)) {
			deadline = at
		}
		if more {
			deadline = time.Now()
		}
		// Re-arm only when the deadline moved: most turns leave it where it
		// was. The drain matters only for a buffered timer channel (the
		// asynchronous GODEBUG asynctimerchan modes), which can hold a stale
		// tick past Stop.
		if !deadline.Equal(armed) {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			armed = deadline
			if !deadline.IsZero() {
				timer.Reset(max(time.Until(deadline), 0))
			}
		}
		if !armed.IsZero() {
			wake = timer.C
		}
		select {
		case <-s.stop:
			return
		case <-packets.notify:
			// Handle a burst before the next send pass, so one ACK can cover
			// it (RFC 9000 section 13.2.2) rather than one per pair. Stop is
			// seen at the loop's next wait, at most a bounded burst later.
			// Readers of streams the burst delivers to wake once, at its end.
			s.wakes.Begin()
			// weight is the burst's cost against maxReceiveBurst; datagrams
			// counts them, against a cap a connection asks for (Stop).
			for weight, datagrams := 0, 0; weight < maxReceiveBurst; {
				if s.endpoint.closed || (s.endpoint.closeWhenIdle && len(s.endpoint.conns) == 0) {
					break
				}
				p, ok := packets.pop()
				if !ok {
					break
				}
				// A long header (Initial, Handshake) can cost far more than
				// an established packet: it counts for more of the burst.
				long := len(p.data) > 0 && p.data[0]&0x80 != 0
				if !s.handleReceivedTouching(lifetime, p, touch, &wakeAll) {
					s.wakes.Flush()
					return
				}
				weight += burstWeight(long)
				// A control notice (Packet Too Big, a socket error) carries no
				// datagram for a connection's cap.
				if p.tooBig == nil && p.err == nil {
					datagrams++
				}
				// An urgent ACK (scheduleACK) goes out with the next send
				// pass, not after the rest of the burst.
				if s.wakes.Stop(datagrams) {
					break
				}
			}
			s.wakes.Flush()
			enlarged = packets.maybeShrink(time.Now())
			// The notification stood for everything queued: re-arm it for
			// what this burst left, after the send pass and commands.
			if packets.len() > 0 {
				packets.rearm()
			}
			replied = false
			signal()
			// A goroutine this loop readies runs on this P, but not before the
			// loop blocks or yields: the runtime keeps it in the P's runnext
			// slot, which other Ps steal only after a delay. The loop's next
			// send pass can take a syscall's time first, an ACK or a staged
			// write, so a burst that completed a parked command (an
			// OpenStreamSync its MAX_STREAMS answered, a Write its ACKs made
			// room for) lets that goroutine run now. In a droplet's RPC
			// exchange, AcceptStream, then a parked command, ran 17 µs after
			// its reply without this, 1.7 µs with it; it now waits on the
			// accept queue's channel instead (accept_queue.go).
			if replied {
				runtime.Gosched()
			}
		case p := <-s.forwarded:
			if !s.handleReceivedTouching(lifetime, p, touch, &wakeAll) {
				return
			}
			signal()
		case <-s.nudge:
			// Writers staged bytes: the next iteration drains them, then sends.
		case <-s.writerNotify:
			// A socket writer posted results: the next iteration settles them.
		case p := <-s.resetHandoffs:
			if c := s.handleShardReset(p); c != nil {
				touch(c)
			}
			signal()
		case result := <-s.returned:
			// Only a local connection the return changed is woken; a discarded
			// or forwarded return changed nothing here.
			if c := s.handleResetReturn(result, time.Now()); c != nil {
				touch(c)
			}
			signal()
		case <-s.publicationChanged:
			broadcast()
		case request := <-s.foreignWrites:
			s.foreignWriter.capacityAvailable()
			n, err := s.writeForeignPacket(request)
			request.complete(n, err)
		case <-s.routesChanged:
			s.endpoint.router.pruneForwardRoutes()
			if s.foreignWriter != nil {
				s.foreignWriter.pruneReservations()
			}
			s.endpoint.router.applyForwardUpdates()
			broadcast()
		case cmd := <-s.commands:
			if cmd.park != nil {
				attempt(cmd.park)
				signal()
				break
			}
			err := cmd.ctx.Err()
			if err == nil {
				cmd.conn.runPrepare()
				err = cmd.run(s.endpoint)
				if cmd.notify && !errors.Is(err, errOperationWouldBlock) {
					if cmd.conn != nil {
						touch(cmd.conn)
						signal()
					} else {
						broadcast()
					}
				}
			}
			cmd.reply <- serverResult{err: err}
		case now := <-shrink:
			shrinkArmed = false
			enlarged = packets.maybeShrink(now)
		case <-wake:
			// A tick can wait unconsumed while the owner handles other events,
			// and its deadline can still be the earliest: act on the time now,
			// not the tick's, or a deadline that passed meanwhile (idle expiry
			// behind a keepalive) would be judged early.
			now := time.Now()
			armed = time.Time{}
			activity = true
			s.settleWrites(touch) // before timers act on the packets written
			_ = s.endpoint.handleTimeoutTouching(now, touch)
			s.quiet.look(now)
			signal()
		}
	}
}

// handleReceived consumes one owned buffer, whether read locally or handed off.
// Datagram parsing, authentication and side effects remain on this owner.
func (s *UDPServer) handleReceived(ctx context.Context, p receivedUDP) bool {
	var wakeAll bool
	return s.handleReceivedTouching(ctx, p, func(*Conn) {}, &wakeAll)
}

// forwardPacketTooBig hands a Packet Too Big about this socket to every
// handoff destination with a route through it: a connection moved there
// sends on this socket but is matched only by its new owner. The quoted CID
// is the peer's, which no route maps, so each destination gets the message
// and validates and rate-limits it as its own reader's.
func (s *UDPServer) forwardPacketTooBig(p receivedUDP) {
	var sent map[*packetHandoff]bool
	for route := range s.endpoint.router.forwardRegistrations {
		if route.revoked.Load() || route.local != p.local || sent[route.target] {
			continue
		}
		if sent == nil {
			sent = make(map[*packetHandoff]bool)
		}
		sent[route.target] = true
		notice := *p.tooBig
		route.target.offer(receivedUDP{local: p.local, tooBig: &notice, forwarded: true})
	}
}

// handleReceivedTouching is handleReceived reporting the connection whose state
// the datagram changed through touch, or setting wakeAll when the change can't
// be attributed to one connection.
func (s *UDPServer) handleReceivedTouching(ctx context.Context, p receivedUDP, touch func(*Conn), wakeAll *bool) bool {
	// A write's result is settled before any datagram that could depend
	// on it: its packets left the host before such a datagram arrived.
	s.settleWrites(touch)
	if p.tooBig != nil {
		if c := s.endpoint.handlePacketTooBig(p.local, p.tooBig, time.Now()); c != nil {
			touch(c)
		}
		if !p.forwarded {
			s.forwardPacketTooBig(p)
		}
		return true
	}
	fast := s.fastFlow(&p)
	if p.err == nil && !p.forwarded && !fast {
		route := s.endpoint.router.forwardRoute(p.data)
		cidSelected := route != nil
		if route == nil && len(s.endpoint.router.forwardRegistrations) != 0 {
			if tuple, err := canonicalPathTuple(p.local, p.peer); err == nil {
				if _, known := s.endpoint.router.routeIdentity(p.data, tuple, true); !known {
					// No CID owner can authenticate this packet. Select across both
					// ownership domains before either can consume a reset token.
					candidate, ambiguous := s.resetSelection(p, time.Now())
					if ambiguous {
						releaseReadBuffer(p.buffer)
						return true
					}
					route = candidate.route
				}
			}
		}
		if route != nil {
			if !p.forwarded && p.local == route.local {
				if cidSelected {
					p.resetReturn = s.reserveResetReturn(p, route, time.Now())
				}
				p.forwarded = true
				p.route = route
				p.resetFallback = !cidSelected
				if route.target.offer(p) {
					return true
				}
			}
			if p.resetReturn != nil {
				p.resetReturn.cancel()
			}
			// A reserved foreign CID never falls through to raw delivery, new
			// connection admission or a stateless reset when forwarding fails.
			releaseReadBuffer(p.buffer)
			return true
		}
	}
	release := true
	defer func() {
		if release {
			releaseReadBuffer(p.buffer)
		}
	}()
	if p.err != nil {
		for route := range s.endpoint.router.forwardRegistrations {
			if route.local == p.local {
				s.endpoint.router.removeForwardRoute(route)
			}
		}
		*wakeAll = true
		s.endpoint.failLocalSocket(p.local, p.err)
		s.closeFailedSocket(p.local)
		return len(s.endpoint.locals) != 0
	}
	if p.forwarded {
		// Only authenticated progress on the one connection the source matched
		// wakes anyone: junk carrying a known CID wakes no one.
		conn, stopFallback := s.endpoint.handleForwardedDatagramConn(p, time.Now())
		if stopFallback {
			touch(conn)
		} else if conn != nil {
			s.quiet.watch(conn)
		}
		if ticket := p.resetReturn; ticket != nil {
			p.resetReturn = nil
			if ticket.complete(p, stopFallback) {
				release = false
			}
		}
		return true
	}
	if !fast && s.captureNonQUIC(p.data, p.local, p.peer) {
		touch(nil) // a raw reader may be waiting
		return true
	}
	before, admitted := s.endpoint.authenticatedDatagrams, len(s.endpoint.conns)
	var conn *Conn
	var response *Outbound
	var receiveErr error
	s.endpoint.routedAuthenticated = false
	if fast {
		s.fastDatagrams++
		if p.marking > ECNCE && p.marking != ECNUnknown {
			conn, receiveErr = nil, errors.New("quic: invalid ECN codepoint")
		} else {
			conn, receiveErr = s.endpoint.receiveFlow(&s.flow, p.data, p.local, p.peer, time.Now(), p.marking)
		}
	} else {
		conn, response, receiveErr = s.endpoint.handleNetworkDatagramECN(ctx, p.data, p.local, p.peer, time.Now(), p.marking)
	}
	// Remember the flow a routed datagram authenticated on; forget it once a
	// datagram of it doesn't.
	if s.endpoint.routedAuthenticated {
		if !fast {
			s.rememberFlow(conn, &p)
		}
	} else if fast {
		s.flow = flowEntry{}
	}
	// The endpoint returns the connection a datagram routed to whether or not
	// it authenticated, or another connection whose reset token matched it.
	// Only progress counts: an authenticated packet, a stateless reset, or a
	// newly admitted connection.
	progressed := s.endpoint.authenticatedDatagrams != before || errors.Is(receiveErr, ErrStatelessReset) || len(s.endpoint.conns) != admitted
	if conn != nil && progressed {
		touch(conn)
	} else if conn != nil {
		s.quiet.watch(conn)
	} else if s.endpoint.authenticatedDatagrams != before {
		// Authenticated progress this loop can't attribute. Unauthenticated
		// datagrams change no connection, so junk never wakes anyone.
		*wakeAll = true
	}
	if s.endpoint.authenticatedDatagrams == before && !errors.Is(receiveErr, ErrStatelessReset) {
		if route := s.endpoint.router.foreignResetMatch(p.data, p.local, p.peer); route != nil {
			p.forwarded, p.resetFallback, p.route = true, true, route
			if route.target.offer(p) {
				release = false
			}
			// Matched reset hints never fall through to stateless reset output.
			return true
		}
		// Neither a connection here nor a reset token of one took it. A
		// stateless reset's random ID can hash to any shard, so let the shard
		// holding its token, if any, check it. A handed-off datagram gets no
		// stateless reset from us even if that shard rejects it: sending one
		// is optional (RFC 9000 section 10.3), and answering what may be the
		// peer's own reset is the case to avoid.
		if !progressed && s.handOffShardReset(p) {
			release = false
			return true
		}
	}
	if response != nil {
		_, _ = s.writeOutbound(response)
	}
	return true
}

func (s *UDPServer) invoke(ctx context.Context, run func(*ServerEndpoint) error, notify bool) (serverResult, error) {
	cmd := serverCommand{ctx: ctx, run: run, notify: notify, reply: make(chan serverResult, 1)}
	return s.submit(cmd)
}

func (s *UDPServer) submit(cmd serverCommand) (serverResult, error) {
	select {
	case <-cmd.ctx.Done():
		return serverResult{}, cmd.ctx.Err()
	case <-s.done:
		return serverResult{}, ErrEndpointClosed
	case s.commands <- cmd:
	}
	// Once submitted, receive the outcome even if cancellation races execution.
	// Otherwise Accept could consume a connection and then lose it to cancellation.
	select {
	case result := <-cmd.reply:
		return result, result.err
	case <-s.done:
		// A command that itself stops the endpoint replies before done closes;
		// both are then ready, and its outcome must win.
		select {
		case result := <-cmd.reply:
			return result, result.err
		default:
			return serverResult{}, ErrEndpointClosed
		}
	}
}

// Do executes one bounded operation on the socket's owner goroutine. The
// callback must not retain mutable endpoint state for access outside Do.
func (s *UDPServer) Do(ctx context.Context, run func(*ServerEndpoint) error) error {
	_, err := s.invoke(ctx, run, true)
	return err
}

// DoConn is Do for an operation on one connection: it wakes that connection's
// waiters and unkeyed ones, not every connection's.
func (s *UDPServer) DoConn(ctx context.Context, c *Conn, run func(*ServerEndpoint) error) error {
	_, err := s.submit(serverCommand{ctx: ctx, run: run, notify: true, conn: c, reply: make(chan serverResult, 1)})
	return err
}

// Wait retries a nonblocking operation when endpoint activity might allow it
// to progress. The callback runs on the owner goroutine and returns ready=false
// only if it made no progress and needs another event. It must not retain caller
// buffers for later use. Failed readiness checks do not wake other waiters,
// preventing blocked operations from repeatedly waking each other.
func (s *UDPServer) Wait(ctx context.Context, run func(*ServerEndpoint) (ready bool, err error)) error {
	return s.WaitConn(ctx, nil, run)
}

// WaitConn is Wait for an operation that only activity on c can unblock: a
// stream, datagram or handshake wait. It retries when c receives, sends, has a
// due timer, is removed or is the target of a keyed command, or when the owner
// sees activity it can't attribute; not on every other connection's activity.
// A nil c is Wait.
func (s *UDPServer) WaitConn(ctx context.Context, c *Conn, run func(*ServerEndpoint) (ready bool, err error)) error {
	pc := newParkedCommand(ctx, c, run)
	select {
	case <-ctx.Done():
		pc.recycle() // never submitted
		return ctx.Err()
	case <-s.done:
		pc.recycle()
		return ErrEndpointClosed
	case s.commands <- serverCommand{ctx: ctx, conn: c, park: pc}:
	}
	// The owner replies once, when the operation completes; while it waits
	// it stays parked there.
	select {
	case r := <-pc.reply:
		pc.recycle() // the reply was the owner's last use of it
		return r.err
	case <-s.done:
		return s.awaitReply(pc)
	case <-ctx.Done():
		return s.cancelParked(pc)
	}
}
func (s *UDPServer) Accept(ctx context.Context) (*Conn, netip.AddrPort, error) {
	c, peer, _, err := s.acceptListener(ctx, 0)
	return c, peer, err
}

// AcceptListener waits only for the listener identified by generation. A close
// followed by a restart cannot redirect a blocked call to the new listener.
func (s *UDPServer) AcceptListener(ctx context.Context, generation uint64) (*Conn, netip.AddrPort, error) {
	if generation == 0 {
		return nil, netip.AddrPort{}, ErrListenerClosed
	}
	c, peer, _, err := s.acceptListener(ctx, generation)
	return c, peer, err
}

// AcceptOwned is Accept for the listener identified by generation, or the
// current one when generation is zero, that also returns the runtime owning
// the connection. With sharded owners that is not always s, and every later
// operation on the connection must go through its owner.
func (s *UDPServer) AcceptOwned(ctx context.Context, generation uint64) (*Conn, netip.AddrPort, *UDPServer, error) {
	return s.acceptListener(ctx, generation)
}

func (s *UDPServer) acceptListener(ctx context.Context, generation uint64) (*Conn, netip.AddrPort, *UDPServer, error) {
	for {
		select {
		case <-s.done:
			return nil, netip.AddrPort{}, nil, ErrEndpointClosed
		default:
		}
		if err := ctx.Err(); err != nil {
			return nil, netip.AddrPort{}, nil, err
		}
		entry, wake, err := s.accepts.pop(generation)
		if err != nil {
			return nil, netip.AddrPort{}, nil, err
		}
		if entry.conn == nil {
			select {
			case <-ctx.Done():
				return nil, netip.AddrPort{}, nil, ctx.Err()
			case <-s.done:
				return nil, netip.AddrPort{}, nil, ErrEndpointClosed
			case <-wake:
			}
			continue
		}
		// Only the connection's owner may validate the claim.
		owner := s
		if entry.owner != nil && entry.owner.runtime != nil {
			owner = entry.owner.runtime
		}
		// The pop claimed the connection, so validate it even if ctx is canceled
		// meanwhile: giving up here would lose a connection no other Accept can
		// return.
		var peer netip.AddrPort
		var ok bool
		_, err = owner.invoke(context.Background(), func(e *ServerEndpoint) error {
			var err error
			peer, ok, err = e.acceptPopped(entry.conn, generation)
			return err
		}, false)
		if err != nil {
			return nil, netip.AddrPort{}, nil, err
		}
		if ok {
			return entry.conn, peer, owner, nil
		}
	}
}

type connectionWatch struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
}

// ConnectionContext obtains an owner-managed lifetime context for an admitted
// connection. It is canceled on connection failure, local close, or shutdown.
func (s *UDPServer) ConnectionContext(ctx context.Context, c *Conn) (context.Context, error) {
	var lifetime context.Context
	_, err := s.invoke(ctx, func(e *ServerEndpoint) error {
		if c.lifetimeContext != nil {
			lifetime = c.lifetimeContext
			return nil
		}
		if watch, ok := s.watches[c]; ok {
			lifetime = watch.ctx
			return nil
		}
		var cancel context.CancelCauseFunc
		lifetime, cancel = context.WithCancelCause(context.Background())
		if c.err != nil {
			cancel(c.err)
			return nil
		}
		if _, ok := e.router.entries[c]; !ok || c.closed {
			cancel(ErrEndpointClosed)
			return nil
		}
		s.watches[c] = connectionWatch{lifetime, cancel}
		return nil
	}, false)
	return lifetime, err
}

// Done is closed after endpoint disposal, reader shutdown and borrowed socket release.
func (s *UDPServer) Done() <-chan struct{} { return s.done }

// stopRuntime stops this owner and, when sharded, every shard sharing its
// socket: the socket and its reader are shared, so one cannot outlive the rest.
func (s *UDPServer) stopRuntime() {
	// All stop first: a shard may be writing on a socket another one closes.
	for _, shard := range s.group() {
		shard.once.Do(func() { close(shard.stop) })
	}
	for _, shard := range s.group() {
		shard.socketsOnce.Do(shard.closeSockets)
	}
}

func (s *UDPServer) stopping() bool {
	select {
	case <-s.stop:
		return true
	default:
		return false
	}
}

// group returns every owner behind this runtime's reader, this one included.
func (s *UDPServer) group() []*UDPServer {
	if s.shards == nil {
		return []*UDPServer{s}
	}
	return s.shards.servers
}

func (s *UDPServer) closeSockets() {
	s.socketMu.Lock()
	defer s.socketMu.Unlock()
	for address, socket := range s.sockets {
		if s.borrowedSocket != nil && address == s.primaryAddress {
			_ = socket.SetDeadline(time.Now())
		} else {
			socket.Close()
		}
	}
}

// outboundSocket is the socket out is written on.
func (s *UDPServer) outboundSocket(out *Outbound) net.PacketConn {
	connection, _ := s.outboundRoute(out)
	return connection
}

// outboundRoute is the socket out is written on and the source address the
// datagram must name: set only when a wildcard socket carries out.Local.
func (s *UDPServer) outboundRoute(out *Outbound) (net.PacketConn, packetSource) {
	connection := s.packetConn
	if connection == nil {
		connection = s.socket
	}
	if out.Local.IsValid() {
		local := canonicalPeer(out.Local)
		e := s.endpoint
		if e.locals == nil || local.Addr().IsUnspecified() {
			return s.sockets[local], packetSource{}
		}
		// Resolve through the live registry: a removed socket stays in
		// s.sockets, closed, and must not shadow a wildcard that carries
		// its address now.
		switch socket := registeredSocket(e.locals, e.v6Only, local); {
		case socket == local:
			return s.sockets[local], packetSource{}
		case socket.IsValid():
			return s.sockets[socket], sourceAddress(local.Addr())
		}
		return s.sockets[local], packetSource{}
	}
	return connection, packetSource{}
}

func (s *UDPServer) writeOutbound(out *Outbound) (int, error) {
	connection, src := s.outboundRoute(out)
	if connection == nil {
		return 0, errPathBinding
	}
	socket, udp := connection.(*net.UDPConn)
	if udp && socket == nil {
		return 0, errPathBinding
	}
	if !udp {
		if controlSocket, ok := connection.(OOBCapablePacketConn); ok {
			return writeWithECNFallback(out, func(marking recovery.ECNMark) (int, error) {
				return writeDatagramFrom(controlSocket, out.Data, out.Peer, src, marking)
			})
		}
		if out.ECN != recovery.NotECT {
			if out.ecn.sent == nil || !out.ecn.reject() {
				return 0, errors.New("quic: ECN marking on generic PacketConn")
			}
			out.ECN = recovery.NotECT
		}
		return connection.WriteTo(out.Data, net.UDPAddrFromAddrPort(out.Peer))
	}
	if out.ECN != recovery.NotECT {
		return writeWithECNFallback(out, func(marking recovery.ECNMark) (int, error) {
			return writeDatagramFrom(socket, out.Data, out.Peer, src, marking)
		})
	}
	if src.addr.IsValid() {
		return writeDatagramFrom(socket, out.Data, out.Peer, src, recovery.NotECT)
	}
	return writePlainDatagram(socket, out.Data, out.Peer)
}

// PrimaryAddress is the address of the server's first socket, as parsed when
// the server was made.
func (s *UDPServer) PrimaryAddress() netip.AddrPort { return s.primaryAddress }
