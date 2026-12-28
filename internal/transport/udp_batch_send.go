package transport

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/getlantern/photon/internal/recovery"
)

// gsoDisabled turns GSO off for every socket, for debugging or for paths
// where segmentation misbehaves.
var gsoDisabled = os.Getenv("PHOTON_DISABLE_GSO") != ""

// gsoSocket returns out's socket if it segments sends, probing it once.
func (s *UDPServer) gsoSocket(out *Outbound) *net.UDPConn {
	if gsoDisabled {
		return nil
	}
	socket, ok := s.outboundSocket(out).(*net.UDPConn)
	if !ok || socket == nil {
		return nil
	}
	on, probed := s.gso[socket]
	if !probed {
		if s.gso == nil {
			s.gso = make(map[*net.UDPConn]bool)
		}
		on = gsoSupported(socket)
		s.gso[socket] = on
	}
	if on {
		// Another shard sharing the socket may have seen the kernel reject a
		// segmented send on it.
		if _, failed := s.gsoFailures().Load(socket); failed {
			on = false
			s.gso[socket] = false
		}
	}
	if !on {
		return nil
	}
	return socket
}

// sendBatch extends first, a packet the endpoint just built, into a GSO
// batch of up to limit packets from the same connection, and writes it. It
// reports how many packets it wrote, and whether the write failed, or 0 if
// first can't open a batch, in which case the caller writes first as usual.
// A batch of one packet is handed back the same way, so it keeps the
// single-packet error handling.
func (s *UDPServer) sendBatch(first *Outbound, limit int, packetStorage []byte, now time.Time) (int, bool) {
	if limit < 2 || first.Conn == nil || !first.Conn.moreToSend() || !s.endpoint.batchable(first) {
		return 0, false
	}
	socket := s.gsoSocket(first)
	if socket == nil {
		return 0, false
	}
	_, src := s.outboundRoute(first)
	first.Conn.padFullPackets = true
	storage := batchStorage.Get().(*batchBuffers)
	queued := false
	defer func() {
		if queued {
			return // the writer has the buffers until the owner settles it
		}
		// The descriptors point at send items: let them go with their
		// connection, not live on in the pool.
		clear(storage.packets[:])
		clear(storage.jobs[:])
		batchStorage.Put(storage)
	}()
	segment := len(first.Data)
	// Decide before building whether the batch is bound for the writer, as
	// below decides after, so the writer can seal its further packets.
	c := first.Conn
	var w *socketWriter
	if c.queuedWrites > 0 || !c.probesHeldSoon(now) {
		w = s.writerFor(socket)
	}
	deferSeal := w != nil && (c.queuedWrites > 0 || !w.full())
	batch, packets, jobs, err := s.endpoint.extendBatchJobs(first, limit, packetStorage, storage.data[:0], storage.packets[:0], storage.jobs[:0], deferSeal, now)
	if len(packets) == 1 {
		// first.Data is still in packetStorage unless building the next
		// packet failed part way: only then does it need a copy. The first
		// packet is sealed when it's built, so it has no job.
		if err != nil {
			first.Data = append([]byte(nil), batch...)
		}
		return 0, false
	}
	// Hand the batch to the socket's writer when the connection has more to
	// build meanwhile, or must, to keep the order of what it already queued
	// (docs/PIPELINED_SENDS.md). A lone batch is written here: the handoff
	// would only add a goroutine switch.
	if c.queuedWrites > 0 || (c.moreToSend() && !c.probesHeldSoon(now)) {
		if w == nil {
			w = s.writerFor(socket)
		}
		if c.queuedWrites > 0 || !w.full() {
			entry := newWriteEntry(c, storage, batch, segment, first, src, packets)
			entry.jobs = jobs
			if s.queueWrite(w, entry) {
				queued = true
				return len(packets), false
			}
		}
	}
	// Written here after all: seal what was left for the writer.
	if err := sealJobs(&c.protection, batch, jobs); err != nil {
		s.endpoint.Remove(c)
		return len(packets), true
	}
	return len(packets), !s.endpoint.writeBatch(udpBatchWriter{s, socket, first.Peer, src}, first, batch, segment, packets, now)
}

// batchBuffers hold a batch while it is built and written, pooled rather
// than kept per socket owner: a dialed connection has an owner of its own,
// and most of them are idle most of the time.
type batchBuffers struct {
	data    [maxBatchBytes]byte
	packets [maxGSOSegments]batchPacket
	jobs    [maxGSOSegments]sealJob
}

var batchStorage = sync.Pool{New: func() any { return new(batchBuffers) }}

// batchWriter writes a batch to its peer: whole, segmented by the kernel,
// or one datagram at a time once the device turns out unable to segment.
type batchWriter interface {
	writeSegmented(batch []byte, segment int, marking recovery.ECNMark) error
	writeDatagram(datagram []byte, marking recovery.ECNMark) error
	disableSegmentation()
}

type udpBatchWriter struct {
	server *UDPServer
	socket *net.UDPConn
	peer   netip.AddrPort
	src    packetSource
}

func (w udpBatchWriter) writeSegmented(batch []byte, segment int, marking recovery.ECNMark) error {
	_, err := writeGSOFrom(w.socket, batch, segment, w.peer, w.src, marking)
	return err
}

func (w udpBatchWriter) writeDatagram(datagram []byte, marking recovery.ECNMark) error {
	return writeDatagramTo(w.socket, datagram, w.peer, w.src, marking)
}

func (w udpBatchWriter) disableSegmentation() { w.server.stopSegmenting(w.socket) }

// stopSegmenting turns GSO off for socket after the kernel rejected a
// segmented send. Owner only.
func (s *UDPServer) stopSegmenting(socket *net.UDPConn) {
	if s.gso != nil {
		s.gso[socket] = false
	}
	s.gsoFailures().Store(socket, struct{}{})
}

func (s *UDPServer) gsoFailures() *sync.Map {
	if s.shards != nil {
		return &s.shards.servers[0].gsoFailed
	}
	return &s.gsoFailed
}

// SegmentingSocket returns the socket that sends from local and whether it
// segments sends (GSO), probing it once. Owner only.
func (s *UDPServer) SegmentingSocket(local netip.AddrPort) (*net.UDPConn, bool) {
	socket := s.gsoSocket(&Outbound{Local: local})
	return socket, socket != nil
}

// StillSegmenting reports whether socket, which SegmentingSocket found
// segmenting, still does: the kernel hasn't since rejected a segmented send
// on it. Safe from any goroutine.
func (s *UDPServer) StillSegmenting(socket *net.UDPConn) bool {
	if socket == nil {
		return false
	}
	_, failed := s.gsoFailures().Load(socket)
	return !failed
}

// writeBatch writes a batch and handles its failure as each packet's own
// write failing would have. It reports whether the write succeeded.
func (e *ServerEndpoint) writeBatch(w batchWriter, first *Outbound, batch []byte, segment int, packets []batchPacket, now time.Time) bool {
	c, marking := first.Conn, first.ECN
	err := w.writeSegmented(batch, segment, marking)
	if err != nil && marking != recovery.NotECT && unsupportedECNError(err) && c.recovery.RejectBatchECN(len(packets)) {
		// The path can't carry the marking: send the batch again unmarked.
		marking = recovery.NotECT
		err = w.writeSegmented(batch, segment, marking)
	}
	if err == nil {
		return true
	}
	if gsoUnsupportedError(err) {
		// The device can't segment: stop batching on this socket and send
		// the packets one at a time.
		w.disableSegmentation()
		for start := 0; start < len(batch); start += segment {
			if err := w.writeDatagram(batch[start:min(start+segment, len(batch))], marking); err != nil {
				// Some of the batch may be on the wire, so it can't be
				// rolled back whole.
				if !c.outlasts(err) {
					e.Remove(c)
				}
				return false
			}
		}
		return true
	}
	if c.outlasts(err) {
		return false // its packets count as sent, and lost
	}
	if !errors.Is(err, syscall.EMSGSIZE) || !e.rejectBatch(c, packets, segment, first.idleBefore, c.idleRevision, now) {
		e.Remove(c)
	}
	return false
}
