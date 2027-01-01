package transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/getlantern/photon/internal/handshake"
	"github.com/getlantern/photon/internal/packet"
	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
	"github.com/getlantern/photon/qlog"
	"github.com/getlantern/photon/qlogwriter"
)

// initialKeys are a connection's Initial protection keys, by who writes with them.
type initialKeys struct{ client, server *packet.Keys }

// Config describes an established routing context on a single fixed path.
// For a server, PeerCID is the client's first Initial SCID and OriginalDCID is
// that Initial's DCID. A client starts with PeerCID == OriginalDCID and learns
// the server's SCID from an authenticated Initial. Clients process Retry; server
// token generation and validation belong to the future listener/router.
type Config struct {
	// initialKeys, when admission has derived them to check the client's first
	// packet, are the Initial keys of this version and connection ID. NewConn
	// takes them out, as a connection discards its own early on.
	initialKeys initialKeys
	// AdapterData is immutable per-connection metadata owned by the public adapter.
	AdapterData any
	// ConnContext selects incoming connection lifetime metadata before TLS starts.
	ConnContext func(context.Context, netip.AddrPort, bool) (context.Context, error)
	// Trace, when set, is the connection's qlog trace: NewConn adds a producer
	// to it, which the connection closes when it ends.
	Trace qlogwriter.Trace
	// qlogLocal, set by the endpoint on an admission template, is the local
	// address the connection_started event names.
	qlogLocal netip.AddrPort
	// Tracer, on a listener's admission template, returns an incoming
	// connection's trace (or nil) from its lifetime context and original
	// destination CID, once ConnContext and config selection have run.
	Tracer func(ctx context.Context, odcid []byte) qlogwriter.Trace
	// ResetKey is copied by NewConn and derives tokens for all locally issued CIDs.
	ResetKey *ResetKey
	// AdmissionCIDLength chooses generated server CIDs. Zero selects eight bytes
	// with the default generator, or empty IDs with a custom generator.
	AdmissionCIDLength int
	// RotatePeerIDs changes the primary path's peer CID automatically, as
	// quic-go does (peer_rotation.go). The public package always sets it.
	RotatePeerIDs bool
	// GenerateConnectionID supplies local IDs; output is copied and length-checked.
	// It runs on the owner and must not block or reenter connection operations.
	GenerateConnectionID func() ([]byte, error)
	// shardCID, set by a sharded listener with its own GenerateConnectionID,
	// accepts the CIDs that route to the connection's shard. The connection
	// then issues its later CIDs from its stream (cid_stream.go), filtered
	// by it, rather than from GenerateConnectionID.
	shardCID func([]byte) bool
	// admissionRouter is the endpoint router admission registers the new
	// connection with: the admitting Initial can issue CIDs before
	// Router.Add, and they must skip those other connections hold.
	admissionRouter *Router
	// VerifySourceAddress requests Retry for an unvalidated source. Nil requires
	// Retry. Admission invokes this only after Initial integrity verification.
	VerifySourceAddress func(netip.AddrPort) bool
	// RetryWhenBusy requests Retry for every unvalidated source while at least
	// half the listener's connection capacity is in use, whatever
	// VerifySourceAddress says. Without it, Initials from spoofed addresses,
	// each held until its handshake times out, could take every connection
	// slot; with it they can take at most half, and only validated clients
	// are admitted beyond that.
	RetryWhenBusy bool
	// AddressVerified is token evidence supplied to ConfigureClient by admission.
	// Setting it does not grant amplification credit.
	AddressVerified bool
	// ConfigureClient selects connection settings after Initial integrity and
	// address-token processing, before allocating connection/TLS state. The
	// endpoint owner invokes it synchronously; it must not block or reenter.
	// The input is a shallow template copy: referenced data must not be mutated.
	// Routing/version identity and token policy remain admission-owned. An error
	// refuses admission with a fixed CONNECTION_REFUSED response, without
	// exposing the local error text to the peer. Nil preserves the template.
	ConfigureClient            func(Config, netip.AddrPort) (Config, error)
	MaxStreamReceiveWindow     uint64
	MaxConnectionReceiveWindow uint64
	// AcceptEarly exposes server connections after ClientHello processing.
	// It does not enable acceptance of replayable data.
	AcceptEarly bool
	// EnableEarlyData requires an application policy accepting replayable data.
	EnableEarlyData bool
	// Internal integration gate; public early-data policy and handles are unfinished.
	enableEarlyData bool
	// InitialToken is optional client address-validation evidence.
	InitialToken []byte
	// OnToken runs on the connection owner and must not block or reenter it.
	// The callback owns its token bytes.
	OnToken func([]byte, time.Time)

	// AddressTokens validates previously issued NEW_TOKEN values during server admission.
	AddressTokens           *token.AddressTokens
	DisablePathMTUDiscovery bool
	// CongestionControl selects each path's congestion controller.
	CongestionControl recovery.Algorithm
	// CongestionStates, on a server, keeps clients' saved congestion state
	// for Careful Resume: a connection resumes from its client's on
	// admission and saves its own at close. Nil disables it.
	CongestionStates CongestionStates
	// CarefulResumeMaxJump caps a resumed connection's jump, in bytes. Zero
	// sets no limit beyond half the saved window.
	CarefulResumeMaxJump uint64
	// Enabled only by a runtime that configured nonfragmenting sockets.
	enablePathMTUDiscovery bool
	// Set by the UDP runtime with per-message marking and local-error fallback.
	enableECN bool
	// Set by the UDP runtime: its streams' reads wake once per receive burst.
	wakes *stream.WakeBatch
	// Internal policy gates; public multipath enables server peer-address rebinding.
	allowCandidateMigration bool
	allowFreshCIDMigration  bool
	allowIPMigration        bool
	allowActiveMigration    bool
	// EnableMultipath enables the UDP runtime policy: four paths and automatic CID advertisement.
	EnableMultipath bool
	// EnableMigration installs a base-protocol path owner on concrete sockets.
	EnableMigration bool
	// RequireStreamCreditRelease withholds the MAX_STREAMS credit of a released
	// peer-initiated stream until ReleaseStreamCredit names it.
	RequireStreamCreditRelease bool
	// PreferredAddresses is a server-only list (at most one address per family).
	// The socket owner must register every address before admitting connections.
	PreferredAddresses    []netip.AddrPort
	preferredSocketsReady bool
	// multipathCapacity is an internal owner capability gate. A nonzero value
	// permits advertising multipath; the owner must explicitly activate the
	// bound path interface after confirmation. EnableMultipath selects capacity four.
	multipathCapacity int
	// Negotiation carries client-only history for an attempt following VN.
	Negotiation *VersionNegotiationState
	// CompatibleVersions opts the engine into v1/v2 switching, in server preference order.
	CompatibleVersions []wire.Version
	// InitialPacketSize controls Initial padding and the original confirmed path
	// size. Public adapters normalize their default and clipping policy.
	// Zero uses 1200; accepted explicit sizes are 1200 through 1452.
	InitialPacketSize uint16
	// HandshakeIdleTimeout limits pre-completion inactivity; zero disables this
	// additional local limit. Public adapters supply their default.
	HandshakeIdleTimeout time.Duration
	// HandshakeTimeout bounds time to TLS completion. Zero selects 10 seconds.
	HandshakeTimeout                time.Duration
	KeepAlivePeriod                 time.Duration
	Server                          bool
	Version                         wire.Version
	TLS                             *tls.Config
	LocalCID, PeerCID, OriginalDCID []byte
	// RetrySourceCID is server-only and must come from the router's verified
	// Retry token context. Non-nil means Retry was used, including an empty CID.
	// This field alone does not lift anti-amplification limits.
	RetrySourceCID []byte
	Parameters     wire.TransportParameters
}

// TransportError is a local protocol failure. Receive failures automatically
// prepare CONNECTION_CLOSE; callers must continue servicing closing output.
type TransportError struct {
	Code, FrameType uint64
	Reason          string
}

func (e *TransportError) Error() string {
	return fmt.Sprintf("quic: transport error 0x%x (frame 0x%x): %s", e.Code, e.FrameType, e.Reason)
}

var ErrUnsupportedFrame = errors.New("quic: frame processing not implemented by handshake engine")
var ErrSendBuffer = errors.New("quic: handshake send buffer limit exceeded")
var ErrPeerClosed = errors.New("quic: peer closed connection")

// PeerCloseError preserves an authenticated peer CONNECTION_CLOSE. Application
// distinguishes application codes from transport codes with the same value.
type PeerCloseError struct {
	Application     bool
	Code, FrameType uint64
	Reason          string
}

func (e *PeerCloseError) Error() string {
	return fmt.Sprintf("%v: code 0x%x, reason %q", ErrPeerClosed, e.Code, e.Reason)
}
func (e *PeerCloseError) Unwrap() error { return ErrPeerClosed }
func peerCloseError(f wire.ConnectionCloseFrame) error {
	peer := &PeerCloseError{Application: f.Application, Code: f.ErrorCode, FrameType: f.TriggerFrame, Reason: string(f.Reason)}
	if f.Application {
		return &ApplicationError{Remote: true, ErrorCode: ApplicationErrorCode(f.ErrorCode), ErrorMessage: peer.Reason, cause: peer}
	}
	return &ConnectionTransportError{Remote: true, FrameType: f.TriggerFrame, ErrorCode: TransportErrorCode(f.ErrorCode), ErrorMessage: peer.Reason, cause: peer}
}

const (
	initialSpace     = 0
	handshakeSpace   = 1
	applicationSpace = 2
	maxDeferredBytes = 64 * 1024
	// maxSendBytes bounds everything queued until acknowledged: frames
	// unsent and in flight, with their bookkeeping. Stream data is admitted
	// only up to streamSendLimit, which follows the congestion window.
	maxSendBytes = 16 << 20
	// minStreamSendBytes is streamSendLimit's floor, the stream data a
	// peer that never acknowledges anything can make a connection hold.
	minStreamSendBytes = 1 << 20
	// controlReserve is room beyond stream data kept for control frames,
	// so a full stream limit never leaves a flow-control update or a path
	// response unable to queue, which fails the connection.
	controlReserve = 1 << 20
	// maxPathResponses bounds the PATH_RESPONSEs waiting to be sent, as
	// quic-go does; a peer's further challenges go unanswered until they
	// leave, rather than each costing a frame and a queue shift.
	maxPathResponses = 256
	// streamSendWindows is how many congestion windows of stream data
	// streamSendLimit admits: one in flight, its bookkeeping, about a third
	// more, and the rest unsent, ready as acknowledgments open the window.
	streamSendWindows = 4
	maxSentPackets    = 16384
	// probeHeadroom is ledger space beyond maxSentPackets kept for PTO
	// probes, so a ledger full of packets in flight never stops the probe,
	// or the ACK it carries, that recovery from a silent peer needs. Half
	// is for probes whose PTO is held through outages (armApplication), and
	// half for those that back off.
	probeHeadroom = 64
)

var levels = [3]tls.QUICEncryptionLevel{tls.QUICEncryptionLevelInitial, tls.QUICEncryptionLevelHandshake, tls.QUICEncryptionLevelApplication}
var packetTypes = [3]wire.PacketType{wire.Initial, wire.Handshake, wire.OneRTT}

type sendItem struct {
	delivery *streamItemDelivery
	// ownDelivery is the storage reserveStreamItem gives delivery: a
	// full-size stream item has one from the start, and embedding it spares
	// an allocation per item. A sendItem is never copied, so the pointer
	// stays good; a split's children share it with their root.
	ownDelivery   streamItemDelivery
	frame         wire.Frame
	queued, acked bool
	transmitted   bool
	retireCounted bool // counted in retiresOutstanding until acknowledged
	// reinjected marks STREAM data a faster path resent while it was still
	// in flight on a slower one (nextReinjectedData): the first loss of
	// either copy queues nothing, the other being still in flight.
	reinjected bool
	pack       bool // a packet's several items, in ownDelivery.items (pack.go)
	bytes      int
}
type numberSpace struct {
	authenticatedExpected uint64 // decoding reference, separate from ACK admission
	highestNonProbing     uint64
	haveNonProbing        bool
	received              *Received
	nextPN                uint64
	sentAny               bool
	largestSent           uint64
	sent                  sentItems
	// untracked holds the packet numbers in sent that recovery no longer
	// tracks (declared lost, or abandoned on a path change), kept so a late
	// ACK can still mark their items delivered. ACK processing visits these
	// and the packets recovery reports newly acknowledged, never all of sent.
	untracked map[uint64]struct{}
	// movedBelow is the packet number below which another path took over what
	// this one had in flight (rescueSilentPath).
	movedBelow uint64
	// extraProbe allows a PTO's second probe (allowExtraProbe).
	extraProbe bool
	skip       pnSkipper
	queue      []*sendItem
	queueBase  []*sendItem // the start of queue's array, for push to reuse
	// uniformTail is the queue's last item when a priority scan last found
	// nothing that could outrank its head: one stream's data, none of it a
	// retransmission. Until the tail changes, which anything appended does,
	// the head stays the right choice and the scan is skipped (it would cost
	// a pass over up to maxQueuedFrames items per packet). Anything that
	// reorders or rebuilds the queue, rather than appending or popping its
	// head, must clear it: a reorder can bring the remembered tail back.
	uniformTail           *sendItem
	uniformStream         uint64 // the stream a uniform queue's data belongs to
	ackPending, discarded bool
	unackedEliciting      int       // ack-eliciting packets since the last ACK
	elicitingReceived     int       // ack-eliciting packets received, up to ackDecimationAfter
	ackDueAt              time.Time // when a delayed ACK must be sent; zero if none
}
type deferredPacket struct {
	marking ECN
	data    []byte
	at      time.Time
}

// Conn is the serialized transport engine. Except for explicit atomic snapshot
// accessors, its methods and fields require the endpoint owner's goroutine.
type Conn struct {
	drain       DrainFunc // owner only: moves staged application writes in (SetDrain)
	drainParked bool      // owner only: staged writes wait on credit or queue room
	// nudgedBy is the server whose nudge list holds this connection, nil when
	// none does: a burst of writes lists it once without a map lookup
	// (UDPServer.Nudge). Keyed by server, so a connection that changes owner
	// is never kept off its new owner's list by its old one.
	nudgedBy              atomic.Pointer[UDPServer]
	drainWake             time.Time         // owner only: when the drain must run again although parked (SetDrainWake)
	ackScratch            []recovery.Packet // backs each ACK's Acked (Sent.OnACKInto)
	carefulResume         carefulResumeState
	forwardingBlocked     bool // CID advertisements await foreign reservations.
	forwardsCIDs          bool // Foreign sockets also route this connection's CIDs.
	lifetimeContext       context.Context
	cancelLifetimeContext context.CancelCauseFunc
	statistics            statisticsPublication
	receivedTotals        receiveAccounting
	sentTotals            sendAccounting
	peerRotationAt        uint64 // sentTotals.packets at which the peer CID rotates next (peer_rotation.go)
	// ownerPending is set from a network owner's creation to its activation,
	// which hands path zero to the path engine and refuses once a peer CID
	// has been retired: rotation waits.
	ownerPending bool
	// settledStreamData marks the datagram being handled as STREAM data alone
	// on a settled path (handleBoundMultipathData): it needs no recovery arm
	// and publishes only its received counters (publishDatagramStatistics).
	settledStreamData bool
	// statsSource is statisticsSource as of the last full statistics publish.
	statsSource                           *pathApplication
	loss                                  lossAccounting
	basePacketLimit                       int
	baseMTUFallbackAt                     time.Time
	baseMTUNeedsValidation                bool
	baseMTUChallenge                      *wire.PathChallengeFrame
	lastBaseApplication, lastBaseDatagram bool
	// lastBaseBatchable records whether the last base-path packet may open
	// or join a GSO batch: a 1-RTT application packet that isn't a path
	// challenge or response.
	lastBaseBatchable bool
	// batch constrains the base-path packet builder while the owner holds a
	// GSO batch open for this connection (batch_send.go).
	batch batchConstraint
	// ackFirst has the base engine send a due ACK ahead of queued frames that
	// it could not leave with.
	ackFirst bool
	// padFullPackets pads full-size 1-RTT packets to the packet limit, so
	// they can share a GSO batch's segment size (batch_send.go).
	padFullPackets bool
	// protection is the scratch the owner lends packet protection, which
	// would otherwise allocate per packet sealed or opened: the owner
	// protects one packet at a time.
	protection packet.Scratch
	// resetSynced is what the reset-token index last read this connection's
	// tokens from (reset_token_index.go).
	resetSynced resetSyncKey
	// received is the storage the path engine's receive path decodes each
	// packet into; see decodeMultipathPacketECN.
	received receivedPathStorage
	// queuedWrites counts this connection's entries in its socket writer
	// (writeQueue), queued or being written and not yet settled. While any
	// are, its later packets on that socket queue too, keeping their order,
	// and it builds no probe (send_pipeline.go).
	queuedWrites int
	writeQueue   *socketWriter
	// inWriter counts the same entries from the writer's side: it rises
	// before an entry is queued and falls as the writer posts its result,
	// so the writer can wake the owner when a connection's last one is done.
	inWriter atomic.Int32
	// lastBaseACK records whether the last base-path packet carried a bundled
	// ACK, and lastBaseACKSent the key-phase ackSent before it, so a write
	// rejection that requeues the packet's data can restore both.
	lastBaseACK, lastBaseACKSent bool
	lastBaseACKGeneration        uint64 // key generation that packet used
	// lastPathACK is lastBaseACK for the last multipath packet sent: its path
	// and packet number, and whether it carried a bundled ACK.
	lastPathACK struct {
		bundled, ackSent           bool // bundled: the packet carried an ACK
		batchable                  bool // the packet may open or join a GSO batch
		pathID, number, generation uint64
		ackPath                    uint64 // the path whose packets the ACK is for
	}

	allowConnectionWindowIncrease   func(uint64) bool
	onHandshakeConfirmed            func()
	onHandshakeComplete             func()
	qlogTrace                       qlogwriter.Trace    // immutable after NewConn
	qlog                            qlogwriter.Recorder // owner only; nil when not tracing or once closed
	qlogMetrics                     qlog.MetricsUpdated // owner only: the last metrics recorded
	qlogMetricsSet                  bool
	qlogStarted                     bool                 // owner only: connection_started recorded
	onPrimaryLocal                  func(netip.AddrPort) // owner callback: path 0's local address changed
	earlyRejectedPackets            uint64
	earlyReadExpiry                 time.Time
	earlyInitialized, earlyRejected bool
	// earlyRejectedNow mirrors earlyRejected for other goroutines.
	earlyRejectedNow atomic.Bool
	// onAcceptable runs, on the owner, when the peer opens an acceptable
	// stream (SetOnAcceptable).
	onAcceptable func(uni bool)
	// routeSync caches the last successful Router.Sync (router.go). Owner only.
	routeSync routeSyncCache
	// tuples memoises canonicalPathTuple for received datagrams. Owner only.
	tuples tupleMemo

	// closedFlag: closed, for any goroutine (Ended).
	closedFlag   atomic.Bool
	earlySealed  uint64
	quicBits     [32]byte
	quicBitsLeft uint16
	// datagramECN belongs to the most recently committed serialized packet.
	datagramECN        recovery.ECNMark
	datagramECNCommit  ecnCommit
	addressTokenIssued bool
	remoteSnapshot     atomic.Pointer[netip.AddrPort]
	handshakeRemote    netip.AddrPort
	preferredAttempted bool
	// familyMigrating reserves the connection for one cross-family
	// migration (UDPServer.MigratePath) from its checks to its end.
	familyMigrating bool
	pathSnapshots   atomic.Pointer[pathAddressSnapshot]
	pathContexts    pathContexts // why paths ended, for applications (path_context.go)
	// multipath is populated by an address-aware owner after mutual negotiation.
	multipath             *pathCIDs
	pendingMultipath      []pendingMultipathPacket
	pendingMultipathBytes int
	// Serialized frame scratch is never retained by packets or retransmission records.
	payloadScratch             *[defaultPathMTUCeiling]byte // the endpoint's, lent (adopt); a standalone Conn's own, made on first use
	handshakeStarted           time.Time
	retryUsed                  bool
	retryToken, retrySourceCID []byte
	receivedTokens             map[[32]byte]struct{}
	validation                 pathValidation
	datagrams                  datagramBuffer
	pendingDatagrams           int
	pacer                      recovery.Pacer
	pacingAt                   time.Time
	closing                    *closingState
	drainUntil                 time.Time
	sealed                     [3]uint64
	failedAuth, integrityLimit uint64
	idle                       idleActivity
	idleRevision               uint64
	wasCutOff                  bool // as of the last noteCutOff
	idleCorrected              correctedIdle
	lastSentAt                 time.Time // of the last packet in idle
	elicitedRevision           uint64    // idleRevision after the last ack-eliciting packet
	pendingWrite               *pendingForeignWrite
	packetRoutes               *packetRouteReservations // scoped to serialized packet construction
	keepAliveAttempt           time.Time
	authenticatedPackets       uint64
	config                     Config
	streams                    streamSet
	completedReads             map[uint64]*streamState
	readsMu                    sync.Mutex                  // guards readsDue and readsSet
	readsDue                   []uint64                    // streams the application read from, for the owner to account (NoteRead)
	readsSpare                 []uint64                    // owner only: the array processReads swaps in for readsDue, reused
	readsSet                   map[uint64]struct{}         // members of readsDue
	readsStopped               bool                        // the connection left its owner: NoteRead refuses (stopReads)
	failure                    atomic.Pointer[error]       // c.err, published by fail for other goroutines (Failure)
	openable                   [2]atomic.Uint64            // local streams the application may open in all, by direction (OpenableStreams)
	claimFlow                  atomic.Pointer[stream.Flow] // for NewClaimedReceive: the connection's receive flow
	claimWindow                atomic.Uint64               // for NewClaimedReceive: a local bidirectional stream's receive window
	prepare                    func()                      // owner only: creates the application's claimed streams (SetPrepare)
	applicationKeys            applicationKeys
	tls                        *handshake.TLS
	initialRead, initialWrite  *packet.Keys
	originalInitialRead        *packet.Keys
	candidateInitial           candidateInitialKeys
	decodeScratch              []byte
	// decodeFrames holds the frames of the last packet decoded into
	// decodeScratch, which they borrow: reused across packets, as the path
	// engine reuses received.frames.
	decodeFrames []wire.Frame
	// quietActive and quietPlace are quietWatch's (quiet.go).
	quietActive           bool
	quietPlace            int
	sendBuffers           [][]byte
	cachedSendBufferBytes int
	sealStorage           []byte // borrowed only during synchronous socket output
	originalVersion       wire.Version
	versionChosen         bool
	spaces                [3]numberSpace
	budget                Amplification
	recovery              *recovery.Sent
	timer                 recovery.Timer
	congestion            recovery.Controller
	probeAllowance        bool    // the next application packet is a PTO probe
	handshakeProbes       int     // datagrams a handshake PTO may still send
	handshakeProbed       bool    // the datagram being built is one of them
	probeOwed             [2]bool // the handshake spaces that PTO has yet to send a packet in
	handshakeACK          bool
	peerCID               []byte
	peerCIDKnown          bool
	initialPeerCID        []byte
	peerIDs               *peerIDs
	localIDs              *localIDs
	peerParams            *wire.TransportParameters
	deferred              []deferredPacket
	deferredBytes         int
	queuedBytes           int
	reservedResetBytes    int
	// admittedWhole is set while TryWriteStreamAll writes a slice it
	// admitted whole, so its chunks don't wait on maxQueuedFrames.
	admittedWhole bool
	// retiresOutstanding counts unacknowledged RETIRE_CONNECTION_IDs by
	// the path they retire on; see checkRetirements.
	retiresOutstanding map[uint64]int
	// retiresRecounted marks a path whose count was taken exactly and hasn't
	// changed since.
	retiresRecounted                     map[uint64]bool
	retireRecounts                       int // exact counts taken, for tests
	complete, confirmed, started, closed bool
	err                                  error
}

func NewConn(config Config) (*Conn, error) {
	config.enableEarlyData = config.enableEarlyData || config.EnableEarlyData
	if len(config.InitialToken) > 512 || (config.Server && len(config.InitialToken) != 0) {
		return nil, errors.New("quic: invalid client Initial token")
	}
	config.InitialToken = clone(config.InitialToken)

	if config.InitialPacketSize == 0 {
		config.InitialPacketSize = minimumQUICMTU
	}
	if config.InitialPacketSize < minimumQUICMTU || config.InitialPacketSize > defaultPathMTUCeiling {
		return nil, errors.New("quic: unsupported initial packet size")
	}
	if config.KeepAlivePeriod < 0 {
		return nil, errors.New("quic: negative keepalive period")
	}
	if config.HandshakeTimeout < 0 || config.HandshakeIdleTimeout < 0 {
		return nil, errors.New("quic: negative handshake timeout")
	}
	if config.HandshakeTimeout == 0 {
		config.HandshakeTimeout = 10 * time.Second
	}
	if !config.Version.Supported() {
		return nil, wire.ErrVersion
	}
	if len(config.LocalCID) > 20 || len(config.PeerCID) > 20 || len(config.OriginalDCID) < 8 || len(config.OriginalDCID) > 20 {
		return nil, errors.New("quic: invalid handshake connection IDs")
	}
	if !config.Server && !bytes.Equal(config.PeerCID, config.OriginalDCID) {
		return nil, errors.New("quic: client peer CID must initially equal original destination CID")
	}
	if config.RetrySourceCID != nil && (!config.Server || len(config.RetrySourceCID) > 20 || bytes.Equal(config.RetrySourceCID, config.OriginalDCID)) {
		return nil, errors.New("quic: invalid server Retry context")
	}
	if config.Negotiation != nil {
		n := config.Negotiation
		validPreference := len(n.Preferences) == 2 && ((n.Preferences[0] == n.Original && n.Preferences[1] == config.Version) || (n.Preferences[1] == n.Original && n.Preferences[0] == config.Version))
		if config.Server || n.Original == config.Version || !validPreference || !n.Original.Supported() {
			return nil, errors.New("quic: invalid version negotiation history")
		}
		config.Negotiation = &VersionNegotiationState{Original: n.Original, Preferences: append([]wire.Version(nil), n.Preferences...)}
	}
	p := config.Parameters
	if config.EnableMigration && config.Server {
		config.allowCandidateMigration, config.allowFreshCIDMigration, config.allowIPMigration = true, true, true
	}
	if config.EnableMultipath {
		config.multipathCapacity = 4
		// RFC 9000 section 9 permits reactive client-address changes only.
		config.allowCandidateMigration = config.Server
		config.allowFreshCIDMigration = config.Server
		config.allowIPMigration = config.Server
	}
	if config.Server && len(config.PeerCID) == 0 && p.InitialMaxPathID != nil {
		// RFC 10069 §2.1: an endpoint advertising multipath MUST use
		// nonzero CIDs both ways, and a client that chose a zero-length
		// one would close on the advertisement. Serve it without multipath,
		// keeping the peer-address rebinding EnableMultipath turned on.
		p.InitialMaxPathID = nil
		config.EnableMultipath, config.multipathCapacity = false, 0
	}
	if config.multipathCapacity < 0 || config.multipathCapacity > 64 || (config.multipathCapacity > 0 && p.InitialMaxPathID == nil) {
		return nil, errors.New("quic: invalid multipath owner configuration")
	}
	if p.InitialMaxPathID != nil && (config.multipathCapacity == 0 || len(config.LocalCID) == 0) {
		return nil, errors.New("quic: multipath advertisement requires a capable owner and nonzero CID")
	}
	if p.PreferredAddress != nil || p.RetrySourceConnectionID != nil || p.StatelessResetToken != nil {
		return nil, errors.New("quic: unsupported handshake-engine parameter feature")
	}
	if config.ResetKey != nil {
		if len(config.LocalCID) == 0 {
			return nil, errors.New("quic: reset key requires nonzero connection IDs")
		}
		key := *config.ResetKey
		config.ResetKey = &key
		if config.Server {
			token := key.token(config.LocalCID)
			p.StatelessResetToken = &token
		}
	}
	if len(config.PreferredAddresses) > 0 {
		if !config.Server || !config.EnableMigration || !config.preferredSocketsReady || len(config.LocalCID) == 0 {
			return nil, errors.New("quic: preferred advertisement requires registered server sockets")
		}
		preferred, err := makePreferredAddressWithGenerator(config.PreferredAddresses, config.LocalCID, config.GenerateConnectionID)
		if err != nil {
			return nil, err
		}
		if config.ResetKey != nil {
			preferred.StatelessResetToken = config.ResetKey.token(preferred.ConnectionID)
		}
		p.PreferredAddress = preferred
	}
	if (config.MaxStreamReceiveWindow != 0 && config.MaxStreamReceiveWindow < max(p.InitialMaxStreamDataBidiLocal, p.InitialMaxStreamDataBidiRemote, p.InitialMaxStreamDataUni)) || config.MaxStreamReceiveWindow > 16<<20 || (config.MaxConnectionReceiveWindow != 0 && config.MaxConnectionReceiveWindow < p.InitialMaxData) || config.MaxConnectionReceiveWindow > wire.MaxVarint {
		return nil, errors.New("quic: invalid maximum receive window")
	}
	if max(p.InitialMaxStreamDataBidiLocal, p.InitialMaxStreamDataBidiRemote, p.InitialMaxStreamDataUni) > 16<<20 {
		return nil, errors.New("quic: stream receive policy exceeds engine capacity")
	}
	config.LocalCID = clone(config.LocalCID)
	config.PeerCID = clone(config.PeerCID)
	config.OriginalDCID = clone(config.OriginalDCID)
	if config.RetrySourceCID != nil {
		config.RetrySourceCID = clone(config.RetrySourceCID)
	}
	p.InitialSourceConnectionID = clone(config.LocalCID)
	if config.Server {
		p.OriginalDestinationConnectionID = clone(config.OriginalDCID)
		if config.RetrySourceCID != nil {
			p.RetrySourceConnectionID = clone(config.RetrySourceCID)
		}
	}
	if p.VersionInformation == nil {
		p.VersionInformation = &wire.VersionInformation{Chosen: config.Version, Available: []wire.Version{config.Version}}
	}
	if p.VersionInformation.Chosen != config.Version {
		return nil, errors.New("quic: configured chosen version differs from packet version")
	}
	if len(config.CompatibleVersions) != 0 {
		config.CompatibleVersions = append([]wire.Version(nil), config.CompatibleVersions...)
		for _, v := range config.CompatibleVersions {
			if !v.Supported() {
				return nil, wire.ErrVersion
			}
		}
	}
	if !config.Server {
		for _, v := range p.VersionInformation.Available {
			if v != config.Version && uint32(v)&0x0f0f0f0f != 0x0a0a0a0a && !(len(config.CompatibleVersions) != 0 && v.Supported()) {
				return nil, errors.New("quic: compatible version switching is not implemented")
			}
		}
	}
	p.DisableActiveMigration = p.DisableActiveMigration || len(config.LocalCID) == 0 || !config.Server || !(config.allowActiveMigration || config.multipathCapacity > 0)
	encoded, err := p.Marshal(config.Server)
	if err != nil {
		return nil, err
	}
	// Own all parameter slices as well as the routing IDs.
	config.Parameters, err = wire.ParseTransportParameters(encoded, config.Server)
	if err != nil {
		return nil, err
	}
	var c *Conn
	var h *handshake.TLS

	if config.enableEarlyData && (config.EnableMultipath || config.multipathCapacity != 0) {
		return nil, errors.New("quic: early data with multipath is not integrated")
	}
	if config.Server && len(config.CompatibleVersions) != 0 {
		constructor := handshake.NewNegotiatingServer
		if config.enableEarlyData {
			constructor = handshake.NewNegotiatingServerWithEarlyData
		}
		h, err = constructor(config.Version, config.TLS, encoded, func(peer wire.TransportParameters) (wire.Version, []byte, error) {
			return c.selectCompatibleVersion(peer)
		})
	} else if config.enableEarlyData {
		h, err = handshake.NewWithEarlyData(config.Server, config.Version, config.TLS, encoded)
	} else {
		h, err = handshake.New(config.Server, config.Version, config.TLS, encoded)
	}

	if err != nil {
		return nil, err
	}
	initialDCID := config.OriginalDCID
	if config.RetrySourceCID != nil {
		initialDCID = config.RetrySourceCID
	}
	clientKeys, serverKeys := config.initialKeys.client, config.initialKeys.server
	config.initialKeys = initialKeys{}
	if clientKeys == nil {
		if clientKeys, serverKeys, err = packet.InitialKeys(config.Version, initialDCID); err != nil {
			h.Close()
			return nil, err
		}
	}
	c = &Conn{originalVersion: config.Version, config: config, tls: h, peerCID: clone(config.PeerCID), peerCIDKnown: config.Server, initialRead: serverKeys, initialWrite: clientKeys}
	c.retryToken = config.InitialToken
	c.initStreams()
	c.localIDs = newLocalIDs(config.LocalCID)
	c.localIDs.resetKey = config.ResetKey
	c.localIDs.generate = config.GenerateConnectionID
	if config.admissionRouter != nil {
		c.localIDs.ids.addRouter(config.admissionRouter, c)
	}
	// Photon's own CIDs come from a stream that never repeats one; an
	// application's generator keeps its CIDs remembered (local_ids.go).
	if (config.GenerateConnectionID == nil || config.shardCID != nil) && len(config.LocalCID) >= 2 {
		if c.localIDs.ids.stream, err = newCIDStream(len(config.LocalCID), config.shardCID); err != nil {
			h.Close()
			return nil, err
		}
	}
	if p.StatelessResetToken != nil {
		id := c.localIDs.active[0]
		id.token, id.hasToken = *p.StatelessResetToken, true
		c.localIDs.active[0] = id
	}
	if err := c.localIDs.reservePreferred(config.Parameters.PreferredAddress); err != nil {
		h.Close()
		return nil, err
	}
	c.recovery, _ = recovery.NewSent(maxSentPackets + probeHeadroom)
	c.recovery.RTT = recovery.NewHandshakeRTT()
	congestion, err := recovery.NewController(config.CongestionControl, uint64(config.InitialPacketSize))
	if err != nil {
		h.Close()
		return nil, err
	}
	// Assigned only on success: a nil *NewReno in the interface would not
	// compare nil.
	c.congestion = congestion
	if config.Server {
		c.initialPeerCID = clone(config.PeerCID)
		c.peerIDs = newPeerIDs(config.PeerCID, config.Parameters.ActiveConnectionIDLimit)
		c.initialRead, c.initialWrite = clientKeys, serverKeys
	} else {
		c.budget.Validate()
	}
	for i := range c.spaces {
		r, _ := NewReceived(32)
		c.spaces[i] = numberSpace{received: r}
	}
	if config.Trace != nil {
		c.qlogTrace = config.Trace
		c.qlog = config.Trace.AddProducer()
	}
	return c, nil
}

// QlogTrace returns the connection's qlog trace, or nil. Safe from any
// goroutine.
func (c *Conn) QlogTrace() qlogwriter.Trace { return c.qlogTrace }

// closeQlog closes the connection's qlog producer once it ends. It runs on
// the owner, which serves other connections, so the Close happens on its own
// goroutine: closing a trace's last producer waits for its output to flush.
func (c *Conn) closeQlog() {
	if r := c.qlog; r != nil {
		c.qlog = nil
		go func() { _ = r.Close() }()
	}
}

// CloseUnusedTrace closes a trace that no connection took a producer from,
// so it closes its output: a trace closes when its last producer does. The
// Close runs on its own goroutine, as closeQlog's does, since it may wait for
// the output to flush and the caller may be the endpoint owner.
func CloseUnusedTrace(trace qlogwriter.Trace) {
	if trace == nil {
		return
	}
	if r := trace.AddProducer(); r != nil {
		go func() { _ = r.Close() }()
	}
}
func clone(b []byte) []byte { out := make([]byte, len(b)); copy(out, b); return out }
func (c *Conn) fail(err error) error {
	if c.err == nil {
		c.err = connectionFailure(err)
		c.recordClosed(c.err)
		// Published first, for the application's writes (Failure): a reader
		// woken below that then writes finds sending ended.
		c.failure.Store(&c.err)
		c.publishOpenable()
		c.wakeAcceptors()
		// The application reads streams directly: from here an incomplete
		// one fails with the connection's error, at once, as reads through
		// the owner did, and drops what it buffered; a complete one stays
		// readable (retainCompletedReads). Before the lifetime context ends,
		// so a caller that wakes on it finds the streams already ended.
		for _, s := range c.streams.objects {
			if s.receive != nil {
				s.receive.End(c.err)
			}
		}
		if c.cancelLifetimeContext != nil {
			c.cancelLifetimeContext(c.err)
		}
		c.onHandshakeComplete = nil
		c.onHandshakeConfirmed = nil
		c.onPrimaryLocal = nil
		if c.payloadScratch != nil {
			clear(c.payloadScratch[:])
		}
		c.tls.Close()
	}
	return c.err
}

// Failure returns the connection's failure once it has failed, or nil. It is
// safe from any goroutine: the application's writes check it, since they
// don't ask the owner.
func (c *Conn) Failure() error {
	if err := c.failure.Load(); err != nil {
		return *err
	}
	return nil
}

// Ended returns the connection's failure, or ErrEndpointClosed once it has
// closed without one, or nil while it lives. It is safe from any goroutine.
func (c *Conn) Ended() error {
	if err := c.Failure(); err != nil {
		return err
	}
	if c.closedFlag.Load() {
		return ErrEndpointClosed
	}
	return nil
}

// wakeAcceptors runs the acceptable hook for both directions once the
// connection has ended, before its streams are retained or dropped: the
// application's accept queue drops what it never took and wakes its waiters.
func (c *Conn) wakeAcceptors() {
	if c.onAcceptable != nil {
		c.onAcceptable(false)
		c.onAcceptable(true)
	}
}

func (c *Conn) check() error {
	if c.err != nil {
		return c.err
	}
	if c.closed {
		return errors.New("quic: connection closed")
	}
	if !c.started {
		return errors.New("quic: connection not started")
	}
	return nil
}

func (c *Conn) Start(ctx context.Context) error {
	if c.started || c.closed {
		return errors.New("quic: connection already started or closed")
	}
	c.started = true
	if c.lifetimeContext == nil {
		// Preserve dial values without making a completed connection depend on
		// the handshake caller's deadline or later cancellation.
		c.lifetimeContext, c.cancelLifetimeContext = context.WithCancelCause(context.WithoutCancel(ctx))
	}
	if err := c.tls.Start(ctx); err != nil {
		return c.fail(err)
	}
	return c.syncTLS()
}
func (c *Conn) Close() error {
	if c.closed {
		return nil
	}
	c.publishStatistics()
	c.saveCongestionState()
	if c.err == nil {
		// Closed without a failure, as when its endpoint shuts down.
		c.recordClosed(ErrEndpointClosed)
	}
	c.closed = true
	c.closedFlag.Store(true)
	c.publishOpenable()
	c.wakeAcceptors()
	if c.pendingWrite != nil {
		c.pendingWrite.release()
	}
	if c.cancelLifetimeContext != nil {
		c.cancelLifetimeContext(ErrEndpointClosed)
	}
	// Readers wait on their streams alone, so stopping must reach each
	// stream; after the context ends, so a reader it wakes finds the cause.
	// A failure ended them already (fail), and Stop leaves that error.
	for _, s := range c.streams.objects {
		if s.receive != nil {
			s.receive.Stop(ErrEndpointClosed)
		}
	}
	// After the context ends: a recorder's Close may wait for it.
	c.closeQlog()
	c.onHandshakeComplete = nil
	c.onHandshakeConfirmed = nil
	c.onPrimaryLocal = nil
	c.closing = nil
	// QUICConn.Close can report the local TLS close-notify generated by
	// cancelling an unfinished handshake. Shutdown itself has no I/O here;
	// protocol failures are returned by the operation that encountered them.
	_ = c.tls.Close()
	// The application reads completed streams directly: keep them, release
	// those it has read to their end, and from here on let a reader complete
	// its own reads (stopReads), before the streams go.
	c.retainCompletedReads()
	c.stopReads()
	c.releaseTransportBuffers()
	c.multipath = nil
	c.peerIDs = nil
	c.localIDs = nil
	c.drainUntil = time.Time{}
	return nil
}
func (c *Conn) HandshakeComplete() bool              { return c.complete }
func (c *Conn) HandshakeConfirmed() bool             { return c.confirmed }
func (c *Conn) ConnectionState() tls.ConnectionState { return c.tls.ConnectionState() }

func spaceFor(t wire.PacketType) (int, bool) {
	switch t {
	case wire.Initial:
		return initialSpace, true
	case wire.Handshake:
		return handshakeSpace, true
	case wire.OneRTT, wire.ZeroRTT:
		return applicationSpace, true
	}
	return 0, false
}
func (c *Conn) readKeys(space int) *packet.Keys {
	if c.spaces[space].discarded {
		return nil
	}
	if space == initialSpace {
		return c.initialRead
	}
	if space == applicationSpace && c.applicationKeys.read != nil {
		return c.applicationKeys.read
	}
	return c.tls.ReadKeys(levels[space])
}
func (c *Conn) writeKeys(space int) *packet.Keys {
	if c.spaces[space].discarded {
		return nil
	}
	if space == initialSpace {
		return c.initialWrite
	}
	if space == applicationSpace && c.applicationKeys.write != nil {
		return c.applicationKeys.write
	}
	if space == applicationSpace && c.sendingEarly() {
		return c.tls.WriteKeys(tls.QUICEncryptionLevelEarly)
	}
	return c.tls.WriteKeys(levels[space])
}

func (c *Conn) enqueue(space int, f wire.Frame, size int) error {
	destination := &c.spaces[space]
	if space == applicationSpace && c.multipath != nil && c.confirmed {
		// Application data goes where applicationEnqueuePath picks when it
		// can. survivingPath, side-effect free like it, is the fallback:
		// for other frames, and for data while no validated, MTU-ready path
		// is usable.
		var id uint64
		ok := false
		switch f.(type) {
		case wire.StreamFrame, wire.DatagramFrame:
			id, ok = c.applicationEnqueuePath()
		}
		if !ok {
			id, ok = c.survivingPath(^uint64(0))
		}
		if !ok {
			return c.fail(&TransportError{Code: 0x10, Reason: "no viable path for application output"})
		}
		destination = c.multipath.path(id).application.space
	}
	if destination.discarded {
		return nil
	}
	if size > c.availableSendBytes() {
		return c.fail(ErrSendBuffer)
	}
	item := &sendItem{frame: f, queued: true, bytes: size}
	if frame, ok := f.(wire.StreamFrame); ok && len(frame.Data) > portableStreamPayload {
		reserve := streamSplitReservation(len(frame.Data))
		if size < len(frame.Data)+32+reserve {
			return c.fail(ErrSendBuffer)
		}
		if err := reserveStreamItem(item, frame); err != nil {
			return c.fail(err)
		}
	}
	c.queuedBytes += size
	if _, ok := f.(wire.DatagramFrame); ok {
		c.pendingDatagrams++
	}
	destination.push(item)
	c.countRetire(item)
	return nil
}
func (c *Conn) syncTLS() error {
	if err := c.syncClientEarly(); err != nil {
		return c.fail(err)
	}
	if !c.config.Server && c.tls.WriteKeys(tls.QUICEncryptionLevelApplication) != nil {
		c.discardEarlyKeys()
	}
	if c.peerParams == nil {
		if encoded, ok := c.tls.PeerParameters(); ok {
			p, err := wire.ParseTransportParameters(encoded, !c.config.Server)
			if err != nil {
				return c.fail(err)
			}
			if err := c.validateVersionInformation(p.VersionInformation); err != nil {
				return c.fail(err)
			}
			if !c.peerCIDKnown {
				return c.fail(errors.New("quic: transport parameters before peer Initial CID"))
			}
			ids := wire.ConnectionIDContext{PeerIsServer: !c.config.Server, InitialSourceConnectionID: c.initialPeerCID, OriginalDestinationConnectionID: c.config.OriginalDCID, RetryUsed: c.retryUsed, RetrySourceConnectionID: c.retrySourceCID}
			if err := p.ValidateConnectionIDs(ids); err != nil {
				return c.fail(err)
			}
			if err := c.validatePeerMultipathParameters(p); err != nil {
				return c.fail(err)
			}
			// RFC 9000 sections 5.1.1 and 18.2 assign sequence 1 to the
			// preferred-address CID, including when address migration is deferred.
			// Register it before exposing parameters so ordinary CID limits,
			// retirement, reset tokens and path-zero adoption include it.
			if preferred := p.PreferredAddress; preferred != nil {
				_, err := c.peerIDs.addWithType(wire.NewConnectionIDFrame{
					Sequence: 1, ConnectionID: preferred.ConnectionID,
					StatelessResetToken: preferred.StatelessResetToken,
				}, 0)
				if err != nil {
					return c.fail(err)
				}
			}
			c.peerParams = &p
			if c.config.Server {
				if err := c.applyPeerStreamLimits(p.EarlyLimits()); err != nil {
					return c.fail(err)
				}
			}
			if p.StatelessResetToken != nil {
				id := c.peerIDs.active[0]
				id.token = *p.StatelessResetToken
				id.hasToken = true
				c.peerIDs.setActive(0, id)
			}
		}
	}
	for _, flight := range c.tls.Drain() {
		space := -1
		for i, l := range levels {
			if flight.Level == l {
				space = i
			}
		}
		if space < 0 {
			return c.fail(errors.New("quic: unsupported TLS encryption level"))
		}
		chunk, err := c.cryptoChunk(space)
		if err == nil && chunk < 1 {
			err = errors.New("quic: token exceeds Initial packet budget")
		}
		if err != nil {
			return c.fail(err)
		}
		for offset := 0; offset < len(flight.Data); {
			end := min(offset+chunk, len(flight.Data))
			frame := wire.CryptoFrame{Offset: flight.Offset + uint64(offset), Data: clone(flight.Data[offset:end])}
			if err := c.enqueue(space, frame, len(frame.Data)); err != nil {
				return err
			}
			offset = end
		}
	}
	if c.peerParams != nil {
		if err := c.issueLocalIDs(); err != nil {
			return err
		}
	}
	if !c.complete && c.tls.Complete() {
		if c.peerParams == nil {
			return c.fail(errors.New("quic: TLS completed without peer parameters"))
		}
		if !c.config.Server {
			if err := c.applyPeerStreamLimits(c.peerParams.EarlyLimits()); err != nil {
				return c.fail(err)
			}
		}
		c.complete = true
		defer c.publishOpenable()
		if c.config.Server {
			c.confirmed = true
			c.discard(handshakeSpace)
			if err := c.enqueue(applicationSpace, wire.HandshakeDoneFrame{}, 1); err != nil {
				return err
			}
			c.sendHandshakeFollowUpsFirst()
		}
		c.notifyHandshakeProgress()
	}
	return nil
}

func (c *Conn) discard(space int) {
	s := &c.spaces[space]
	if s.discarded {
		return
	}
	s.discarded = true
	c.recovery.Discard(recovery.Space(space))
	// The space's packets leave flight with it.
	c.refreshMetrics()
	c.timer.DiscardKeys()
	switch space {
	case initialSpace:
		if c.config.Server {
			c.endProbing(space) // the client has its Handshake keys
		} else {
			c.probeOwed[space] = false
		}
	case handshakeSpace:
		c.handshakeProbes, c.probeOwed = 0, [2]bool{}
	case applicationSpace:
		c.probeAllowance = false
	}
	s.clearACK()
	// Several transmissions can refer to one item, including a queued probe.
	seen := make(map[*sendItem]bool)
	for _, item := range s.queue {
		seen[item] = true
	}
	for _, item := range s.sent.items() {
		seen[item] = true
	}
	for item := range seen {
		if !item.acked {
			c.unqueue(retireSendItem(item))
		}
	}
	s.releaseQueue()
	s.sent, s.untracked = sentItems{}, nil
	if space == initialSpace {
		c.originalInitialRead = nil
		c.candidateInitial = candidateInitialKeys{}
		c.initialRead = nil
		c.initialWrite = nil
	}
	c.tls.DiscardKeys(levels[space])
}

// HandleDatagram accepts an entire UDP payload on the configured peer path.
// The adapter must also deliver otherwise-unroutable datagrams from that peer
// for stateless-reset detection; it must enforce the peer-address association.
// Unauthenticated garbage is silently discarded; authenticated violations fail
// the engine. Typed transport failures and TLS alerts prepare close output;
// the adapter must continue NextDatagram/HandleTimeout while Closing is true.
// Coalesced packets are processed independently.
func (c *Conn) HandleDatagram(data []byte, now time.Time) error {
	return c.HandleDatagramECN(data, now, ECNUnknown)
}

// HandleDatagramECN applies one enclosing IP marking to every processed QUIC
// packet in a datagram. Missing socket metadata must use ECNUnknown.
func (c *Conn) HandleDatagramECN(data []byte, now time.Time, marking ECN) (result error) {
	if marking > ECNCE && marking != ECNUnknown {
		return errors.New("quic: invalid ECN codepoint")
	}
	c.recordReceivedDatagram(data)
	defer c.publishStatistics()

	if c.Closing() {
		return c.receiveClosing(data, now)
	}
	if err := c.check(); err != nil {
		return err
	}
	if err := c.checkHandshakeTimeout(now); err != nil {
		return err
	}

	before := c.authenticatedPackets
	defer func() {
		if result == nil && c.authenticatedPackets == before && c.isStatelessReset(data) {
			result = c.beginDraining(ErrStatelessReset, now)
		}
		result = c.closeReceiveFailure(result, now)
	}()
	if len(data) == 0 || uint64(len(data)) > c.config.Parameters.MaxUDPPayloadSize {
		return nil
	}
	first, err := c.parseHeader(data)
	if err != nil || !c.acceptCID(first) {
		return nil
	}
	if first.Long && first.Version == 0 {
		return c.handleVersionNegotiation(first)
	}
	if first.Type == wire.Retry {
		if !c.acceptPacketVersion(first) {
			return nil
		}
		return c.handleRetry(data, first, now)
	}
	// Known long-header versions have parseable packet boundaries even when
	// their version is no longer accepted. Apply version policy per packet so
	// a late original-version Initial cannot hide a coalesced negotiated packet.
	if c.config.Server && first.Type == wire.Initial && len(data) < 1200 {
		return nil
	}
	// Count this routed datagram once, not once per packet or deferred replay.
	if err := c.budget.Received(len(data)); err != nil {
		return c.fail(err)
	}
	defer c.armTimer(now)
	for rest := data; len(rest) > 0; {
		h, err := c.parseHeader(rest)
		if err != nil {
			break
		}
		raw := rest[:h.PacketLen]
		rest = rest[h.PacketLen:]
		if !bytes.Equal(h.DCID, first.DCID) {
			continue
		}
		if c.config.Server && h.Type == wire.Initial && len(data) < 1200 {
			continue
		}
		if _, err := c.receiveECN(raw, h, now, true, marking); err != nil {
			return err
		}
	}
	return c.replayDeferred()
}
func (c *Conn) acceptCID(h wire.Header) bool {
	if c.localIDs.accept(h.DCID) {
		return true
	}
	initialDCID := c.config.OriginalDCID
	if c.config.RetrySourceCID != nil {
		initialDCID = c.config.RetrySourceCID
	}
	return c.config.Server && bytes.Equal(h.DCID, initialDCID) && ((h.Type == wire.Initial && !c.spaces[initialSpace].discarded) || (h.Type == wire.ZeroRTT && c.config.enableEarlyData))
}

// receive returns ready=false only while keys are unavailable. When keys exist,
// even a packet failing authentication is ready to remove from the deferred list.
func (c *Conn) receive(raw []byte, h wire.Header, now time.Time, buffer bool) (bool, error) {
	return c.receiveECN(raw, h, now, buffer, ECNUnknown)
}

func (c *Conn) receiveECN(raw []byte, h wire.Header, now time.Time, buffer bool, marking ECN) (bool, error) {
	if !c.acceptCID(h) || !c.acceptPacketVersion(h) {
		return true, nil
	}
	if h.Type == wire.ZeroRTT && (!c.config.Server || !c.config.enableEarlyData) {
		return true, nil
	}
	c.expireEarlyKeys(now)
	space, ok := spaceFor(h.Type)
	if !ok {
		return true, nil
	}
	s := &c.spaces[space]
	if s.discarded {
		return true, nil
	}
	keys := c.packetReadKeys(h.Type, space)
	if h.Type == wire.ZeroRTT {
		// Once ClientHello has been processed, missing keys mean rejection or retirement.
		if keys == nil && c.peerParams != nil {
			return true, nil
		}
	}
	if h.Type == wire.Initial && h.Version != c.config.Version {
		if c.config.Server {
			keys = c.originalInitialRead
		} else {
			candidate, err := c.candidateInitialRead(h.Version)
			if err != nil {
				return true, nil
			}
			keys = candidate
		}
	}
	if keys == nil {
		if buffer && len(c.deferred) < 64 && len(raw) <= maxDeferredBytes-c.deferredBytes {
			c.deferred = append(c.deferred, deferredPacket{data: clone(raw), at: now, marking: marking})
			c.deferredBytes += len(raw)
		}
		return false, nil
	}
	if err := c.checkIntegrityLimit(keys); err != nil {
		return true, err
	}
	// Multipath handoff retains decoded frame slices. Other receive paths
	// consume frames synchronously and copy any application/TLS data they keep.
	var decode []byte
	if space != applicationSpace || !c.multipathNegotiated() {
		if cap(c.decodeScratch) < len(raw) {
			c.decodeScratch = make([]byte, len(raw))
		}
		decode = c.decodeScratch[:len(raw)]
	}
	var header, plain []byte
	var pn uint64
	var err error
	if h.Type == wire.OneRTT {
		header, plain, pn, err = c.openApplicationPathInto(decode, 0, raw, h.PNOffset, max(s.authenticatedExpected, s.received.Expected()), now)
	} else {
		header, plain, pn, err = keys.OpenIntoScratch(&c.protection, decode, raw, h.PNOffset, max(s.authenticatedExpected, s.received.Expected()))
	}
	if err != nil {
		return true, c.packetOpenFailure(err)
	}
	if h.Type == wire.Initial && c.peerCIDKnown && !bytes.Equal(c.initialPeerCID, h.SCID) {
		return true, nil
	}
	if !c.config.Server && h.Long && h.Version != c.config.Version {
		if err := c.tls.SetNegotiatedVersion(h.Version); err != nil {
			return true, c.fail(err)
		}
		if err := c.switchVersion(h.Version); err != nil {
			return true, c.fail(err)
		}
	}
	if h.Type == wire.OneRTT {
		c.startEarlyKeyRetirement(now)
	}
	s.authenticatedExpected = max(s.authenticatedExpected, pn+1)
	c.authenticatedPackets++
	c.receivedIdleActivity(now)
	_ = header
	if len(plain) == 0 {
		return true, c.fail(&TransportError{Code: 0xa, Reason: "packet payload has no frames"})
	}
	if h.Type == wire.Initial {
		if c.peerCIDKnown && !bytes.Equal(c.initialPeerCID, h.SCID) {
			return true, nil
		}
		if !c.peerCIDKnown {
			c.peerCID = clone(h.SCID)
			c.peerCIDKnown = true
			c.initialPeerCID = clone(h.SCID)
			c.peerIDs = newPeerIDs(h.SCID, c.config.Parameters.ActiveConnectionIDLimit)
		}
	}
	// Frames borrow the plaintext. Where that is decodeScratch, nothing keeps
	// them past this packet either, so they reuse decodeFrames; a multipath
	// handoff, which retains them, gets a slice of its own.
	var frameStorage []wire.Frame
	if decode != nil {
		clear(c.decodeFrames)
		frameStorage = c.decodeFrames[:0]
	}
	frames, eliciting, err := appendPacketFrames(frameStorage, plain, wire.FrameContext{PacketType: h.Type, SenderIsServer: !c.config.Server, ResetStreamAtEnabled: c.config.Parameters.ResetStreamAt, MaxDatagramFrameSize: c.config.Parameters.MaxDatagramFrameSize, MultipathNegotiated: c.multipathNegotiated()})
	if err != nil {
		return true, c.fail(err)
	}
	if decode != nil {
		c.decodeFrames = frames
	}
	// Initial protection is publicly derivable and cannot establish CID-use
	// evidence. Handshake/1-RTT authentication can, before the owner binds it.
	if h.Type == wire.Handshake || h.Type == wire.OneRTT {
		c.localIDs.noteAuthenticated(h.DCID)
	}
	if h.Type == wire.OneRTT {
		s.noteNonProbing(pn, frames)
	}
	if space == applicationSpace && c.multipath == nil && c.multipathNegotiated() {
		return true, c.retainMultipathBeforeActivationECN(h.DCID, pn, frames, eliciting, len(raw), now, marking)
	}
	previous, hadPrevious := s.received.Largest()
	receipt, err := s.received.RecordECN(pn, now, marking)
	if err != nil {
		return true, c.fail(err)
	}
	if receipt == ForgottenPacket {
		return true, nil
	}
	if eliciting {
		c.endBurstIfUrgent(s.scheduleACK(space, pn, previous, hadPrevious, marking, now, c.ackDelay(), minimumRTT(c.recovery)))
	}
	if receipt == DuplicatePacket {
		return true, nil
	}
	for _, f := range frames {
		switch f := f.(type) {
		case wire.StopSendingFrame, wire.StreamFrame, wire.ResetStreamFrame, wire.ResetStreamAtFrame, wire.StreamDataBlockedFrame, wire.MaxStreamDataFrame, wire.MaxDataFrame, wire.MaxStreamsFrame, wire.DataBlockedFrame, wire.StreamsBlockedFrame:
			if err := c.handleStreamFrame(f); err != nil {
				return true, err
			}
		case wire.PathChallengeFrame:
			// Responses queue at the head, so those waiting are a prefix.
			if waiting := c.spaces[applicationSpace].queue; len(waiting) >= maxPathResponses {
				if _, ok := waiting[maxPathResponses-1].frame.(wire.PathResponseFrame); ok {
					continue
				}
			}
			// The adapter associates this engine with one fixed peer path. Migration
			// will need to retain that path identity with each queued response.
			if err := c.enqueue(applicationSpace, wire.PathResponseFrame{Data: f.Data}, 32); err != nil {
				return true, err
			}
			q := c.spaces[applicationSpace].queue
			response := q[len(q)-1]
			copy(q[1:], q[:len(q)-1])
			q[0] = response
		case wire.PathResponseFrame:
			if err := c.handlePathResponse(f, now); err != nil {
				return true, err
			}
		case wire.DatagramFrame:
			c.receiveDatagram(f.Data)
		case wire.PingFrame:
		case wire.CryptoFrame:
			if s.discarded {
				// An earlier frame in this packet completed the handshake and
				// retired this level's reassembly; the rest can only be duplicates.
				continue
			}
			if !c.config.Server {
				c.versionChosen = true
				c.candidateInitial = candidateInitialKeys{}
			}
			if err := c.tls.HandleCrypto(levels[space], f.Offset, f.Data); err != nil {
				return true, c.fail(err)
			}
			if err := c.syncTLS(); err != nil {
				return true, err
			}
		case wire.AckFrame:
			if err := c.handleAck(space, f, now); err != nil {
				return true, err
			}
		case wire.HandshakeDoneFrame:
			if !c.complete {
				return true, c.fail(&TransportError{Code: 0xa, FrameType: f.Type(), Reason: "HANDSHAKE_DONE before TLS completion"})
			}
			c.confirmed = true
			c.discard(handshakeSpace)
			c.notifyHandshakeProgress()
		case wire.NewTokenFrame:
			c.receiveAddressToken(f.Token, now)
		case wire.NewConnectionIDFrame:
			if c.peerIDs == nil {
				return true, c.fail(errors.New("quic: connection IDs before peer Initial"))
			}
			retired, err := c.peerIDs.add(f)
			if err != nil {
				return true, c.fail(err)
			}
			c.settleRevoked(now)
			c.syncPeerCID()
			if len(c.peerIDs.active[c.peerIDs.current].cid) == 0 {
				return true, c.fail(noCIDLeftError(f.Type()))
			}
			if err := c.checkRetirements(0, len(retired), f.Type()); err != nil {
				return true, c.fail(err)
			}
			for _, seq := range retired {
				if err := c.enqueue(applicationSpace, wire.RetireConnectionIDFrame{Sequence: seq}, 16); err != nil {
					return true, err
				}
			}
		case wire.RetireConnectionIDFrame:
			changed, err := c.localIDs.retire(f.Sequence, h.DCID)
			if err != nil {
				return true, c.fail(err)
			}
			if changed {
				if err := c.issueLocalIDs(); err != nil {
					return true, err
				}
			}
		case wire.ConnectionCloseFrame:
			return true, c.beginDraining(peerCloseError(f), now)
		default:
			return true, c.fail(fmt.Errorf("%w: 0x%x", ErrUnsupportedFrame, f.Type()))
		}
	}
	if c.config.Server && space == handshakeSpace {
		c.budget.Validate()
		c.discard(initialSpace)
	}
	return true, nil
}

func (c *Conn) replayDeferred() error {
	for {
		pending := c.deferred
		c.deferred = nil
		c.deferredBytes = 0
		progress := false
		for _, p := range pending {
			h, err := c.parseHeader(p.data)
			if err != nil {
				continue
			}
			ready, err := c.receiveECN(p.data, h, p.at, false, p.marking)
			if err != nil {
				return err
			}
			if ready {
				progress = true
			} else {
				c.deferred = append(c.deferred, p)
				c.deferredBytes += len(p.data)
			}
		}
		if !progress {
			return nil
		}
	}
}
func (c *Conn) handleAck(space int, f wire.AckFrame, now time.Time) error {
	if space == applicationSpace && c.earlyRejectedPackets != 0 {
		for _, r := range f.Ranges {
			if r.Smallest < c.earlyRejectedPackets {
				return c.fail(&TransportError{Code: 0xa, FrameType: f.Type(), Reason: "acknowledgment of rejected early data"})
			}
		}
	}
	s := &c.spaces[space]
	limited := !c.hasQueuedData() && c.recovery.BytesInFlight < c.congestion.Window()
	exponent := uint8(3)
	maxDelay := 25 * time.Millisecond
	if c.peerParams != nil {
		exponent = uint8(c.peerParams.AckDelayExponent)
		maxDelay = time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
	}
	events, err := c.recovery.OnACKInto(c.ackScratch, recovery.Space(space), f, now, recovery.DecodeACKDelay(f.Delay, exponent), maxDelay, c.confirmed)
	c.ackScratch = events.Acked // consumed below, before this connection's next ACK
	if err != nil {
		return c.fail(&TransportError{Code: 0xa, FrameType: f.Type(), Reason: err.Error()})
	}
	c.loss.recovered(events)
	if space == applicationSpace {
		c.noteKeyPhaseWriteACK(f, now)
	}
	if space == handshakeSpace {
		c.handshakeACK = true
	}
	c.timer.Progress(events, c.config.Server || c.handshakeACK || c.confirmed)
	if events.ECNCongestion {
		c.congestion.OnECN(events.ECNSentAt, now)
	}
	c.onCongestionLoss(events.Lost, events.Rate, now)
	c.congestion.OnACK(recovery.ACKEvent{Acked: events.Acked, Rate: events.Rate, Limited: limited, Flight: c.recovery.BytesInFlight, SmoothedRTT: c.recovery.SmoothedRTT(), Lost: len(events.Lost) > 0, Now: now})
	if c.congestion.ForcesAppLimited() {
		c.recovery.MarkAppLimited()
	}
	c.recordLost(space, events.Lost, false, noPath)
	c.recordMetrics(c.recovery.RTT, c.congestion.Window(), c.recovery.BytesInFlight)
	if len(events.Acked) > 0 {
		if space == applicationSpace {
			c.probeAllowance, s.extraProbe = false, false
		} else {
			c.endProbing(space)
		}
	}
	if err := acknowledgeItems(s, f, events.Acked, func(item *sendItem) error {
		if space == applicationSpace {
			if err := c.ackStreamFrame(item.frame); err != nil {
				return err
			}
		}
		c.uncountRetire(item)
		c.unqueue(item.bytes)
		c.recycleStreamItem(item)
		return nil
	}); err != nil {
		return c.fail(err)
	}
	c.queueLost(space, events.Lost)
	return nil
}
func (c *Conn) queueLost(space int, lost []recovery.Packet) {
	s := &c.spaces[space]
	c.noteReinjectSurvivor(queueLostItems(s, s, lost))
}

// LossDeadline returns the earliest ACK-based time-threshold loss deadline.
// This is not a PTO deadline; unacknowledged tail packets still need probes.
func (c *Conn) LossDeadline() time.Time { at, _, _ := c.recovery.LossTime(); return at }
func (c *Conn) DetectLoss(now time.Time) error {
	if err := c.check(); err != nil {
		return err
	}
	for space := range c.spaces {
		if !c.spaces[space].discarded {
			lost := c.recovery.DetectLoss(recovery.Space(space), now)
			c.onCongestionLoss(lost, recovery.RateSample{}, now)
			c.recordLost(space, lost, true, noPath)
			c.queueLost(space, lost)
		}
	}
	c.recordMetrics(c.recovery.RTT, c.congestion.Window(), c.recovery.BytesInFlight)
	c.armTimer(now)
	return nil
}
func (c *Conn) RTTStats() recovery.RTT { return c.recovery.RTT }

// NextDatagram returns at most one complete packet/datagram. Initial packets
// and ordinary packets use the configured original-path limit.
// Returning bytes commits a send: packet numbers and anti-amplification budget
// are consumed. The caller MUST immediately transmit it or close the engine on
// a write failure. Returned packets must never be edited or resealed.
// Nil means no output, no write keys, or insufficient path credit.
func (c *Conn) NextDatagram(now time.Time) ([]byte, error) {
	c.maybeRotatePeerID()
	b, err := c.nextBaseDatagram(now)
	// A pending foreign write holds a packet in the host send path: the
	// sender is limited by the socket then, not the application. A packet
	// declined for a batch isn't idleness either.
	if b == nil && err == nil && c.pendingWrite == nil && !c.batch.declined {
		c.noteBaseSendIdle()
	}
	return b, err
}

// noteBaseSendIdle marks the base path application limited when a send pass
// found nothing to send though the window had room, so rate samples from
// packets sent until the current flight is delivered are known to understate
// what the path can carry (draft-cheng-iccrg-delivery-rate-estimation). The
// owner runs a send pass after every input, so this also covers ACKs, after
// any loss they declare has been requeued.
func (c *Conn) noteBaseSendIdle() {
	if c.multipath == nil && c.recovery != nil && c.congestion != nil && c.recovery.BytesInFlight < c.congestion.Window() && !c.hasQueuedData() {
		c.recovery.MarkAppLimited()
	}
}

func (c *Conn) nextBaseDatagram(now time.Time) ([]byte, error) {
	if c.pendingWrite != nil && !c.Closing() && !c.Draining() && !c.closed {
		return nil, nil
	}
	c.datagramECN = recovery.NotECT
	c.pacingAt = time.Time{}
	c.batch.declined = false
	if c.Closing() {
		if c.batch.open {
			return c.declineForBatch()
		}
		return c.nextClosingDatagram(now)
	}
	if err := c.check(); err != nil {
		return nil, err
	}
	if err := c.checkHandshakeTimeout(now); err != nil {
		return nil, err
	}

	if err := c.expirePathValidation(now); err != nil {
		return nil, err
	}
	if err := c.updateKeysBeforeLimit(now); err != nil {
		return nil, c.fail(err)
	}
	if c.baseMTUNeedsValidation {
		switch c.validation.state {
		case PathValidated:
			c.baseMTUNeedsValidation = false
		case PathValidationFailed:
			return nil, c.fail(&TransportError{Code: 0x10, Reason: "minimum path size validation failed"})
		}
	}
	c.handshakeProbed = false
	first := initialSpace
	if c.probeOwed[handshakeSpace] {
		order, _ := c.probeOrder(c.nextHandshakeItem(initialSpace), c.nextHandshakeItem(handshakeSpace), 0)
		first = order[0]
	}
	out, err := c.nextSpacePacket(first, nil, now)
	if out == nil && err == nil && first != initialSpace {
		out, err = c.nextSpacePacket(initialSpace, nil, now)
	}
	if c.handshakeProbed && c.handshakeProbes > 0 {
		c.handshakeProbes-- // once, whichever of its packets were probes
	}
	return out, err
}

// nextSpacePacket builds the next base-path packet of the spaces from first
// on, with any that can share its datagram after it. follow is nil unless the
// packet itself is to share the datagram of an earlier one.
func (c *Conn) nextSpacePacket(first int, follow *follower, now time.Time) ([]byte, error) {
	ackRides := false
	for space := first; space < len(c.spaces); space++ {
		if c.batch.open && space != applicationSpace {
			continue // a batch holds only application packets
		}
		s := &c.spaces[space]
		keys := c.writeKeys(space)
		if keys == nil {
			continue
		}
		if space == applicationSpace && !c.probeAllowance && c.probing(space) && c.budget.CanSend(c.probeSize(space, wire.PingFrame{})) {
			// Select a PTO's second probe as it goes: an ACK may have cancelled it.
			if err := c.queueProbe(space); err != nil {
				return nil, c.fail(err)
			}
		}
		haveQueued := c.selectPublishedQueue(s)
		for haveQueued {
			item := s.queue[0]
			if !item.acked {
				frame, datagram := item.frame.(wire.DatagramFrame)
				if space != applicationSpace || c.sendingEarly() || !datagram || datagramFitsPath(frame, c.basePacketPayloadLimit(), len(c.peerCID)) {
					break
				}
				c.unqueue(item.bytes)
				c.pendingDatagrams--
				item.acked, item.queued, item.frame = true, false, nil
			}
			s.queue[0] = nil
			s.queue = s.queue[1:]
			haveQueued = c.selectPublishedQueue(s)
		}
		if c.forwardingBlocked && space == applicationSpace && c.probing(space) && !haveQueued {
			if err := c.enqueue(space, wire.PingFrame{}, 32); err != nil {
				return nil, err
			}
			haveQueued = c.selectPublishedQueue(s)
		}
		if space == applicationSpace {
			c.prioritizeStreams(s)
		}
		var f wire.Frame
		var item *sendItem
		early := space == applicationSpace && c.sendingEarly()
		if early && c.batch.open {
			return c.declineForBatch()
		}
		if early && follow != nil {
			continue
		}
		s.expireACKDelay(now) // a send at or after the deadline carries the ACK
		ackRides = s.ackPending && !early && haveQueued && space == applicationSpace && !c.ackFirst && !c.probing(space) &&
			!c.baseMTUNeedsValidation && c.baseMTUChallenge == nil && ackRidesHead(s, true) && c.canSendBundled(minimumQUICMTU, true, now)
		if s.ackPending && !early && !ackRides && !(haveQueued && (c.probing(space) || space != applicationSpace && c.handshakeDataSendable(s, now))) {
			ack, err := s.received.ackView(now, uint8(c.config.Parameters.AckDelayExponent))
			if err != nil {
				return nil, c.fail(err)
			}
			if space != applicationSpace {
				ack.Delay = 0
			}
			f = ack
		} else if space == applicationSpace && c.baseMTUChallenge != nil {
			f = *c.baseMTUChallenge // held below while writes are queued
		} else if haveQueued {
			if space == initialSpace {
				if err := c.splitQueuedCrypto(); err != nil {
					return nil, c.fail(err)
				}
			}
			item = s.queue[0]
			f = item.frame
		} else {
			continue
		}
		if c.baseMTUNeedsValidation {
			switch f.(type) {
			case wire.StreamFrame, wire.DatagramFrame:
				continue
			}
		}
		if follow != nil && !follow.carries(f) {
			continue
		}
		if _, challenge := f.(wire.PathChallengeFrame); challenge && c.probesHeld() {
			return nil, nil // a path challenge waits for queued writes
		}
		if c.batch.open {
			switch f.(type) {
			case wire.PathChallengeFrame, wire.PathResponseFrame:
				return c.declineForBatch() // path validation is sent alone
			}
		}
		if frame, ok := f.(wire.StreamFrame); ok && !early && len(frame.Data) > portableStreamPayload+c.basePacketPayloadLimit()-minimumQUICMTU {
			if err := c.splitQueuedStream(s, 0, portableStreamPayload); err != nil {
				return nil, c.fail(err)
			}
			item, f = s.queue[0], s.queue[0].frame
		}
		limit, _ := keys.UsageLimits()
		used := c.sealed[space]
		if early {
			used = c.earlySealed
		}
		if used >= limit {
			if early {
				return nil, c.fail(aeadLimitError())
			}
			if space != applicationSpace {
				return nil, c.fail(aeadLimitError())
			}
			if err := c.InitiateKeyUpdateAt(now); err != nil {
				return nil, c.fail(aeadLimitError())
			}
			keys = c.writeKeys(space)
		}
		if item != nil && !reclaimSent(s, c.probing(space) && wire.AckEliciting(f)) {
			// The ledger is full of packets in flight: wait for ACKs.
			continue
		}
		pn := s.nextPN
		if space == applicationSpace && !early {
			pn = s.nextPacketNumber()
		}
		if c.batch.open && pn != s.nextPN {
			// A skip would put an unsent number inside the batch, which
			// then couldn't be rolled back: write the batch first.
			return c.declineForBatch()
		}
		if pn >= wire.MaxVarint {
			return nil, c.exhaustPacketNumbers()
		}
		room := minimumQUICMTU
		if follow != nil {
			room = min(room, follow.room)
		}
		payload, bundledLargest, bundled, err := c.bundleACK(s, space, early, item, f, room, now)
		if err != nil {
			return nil, c.fail(err)
		}
		if early && wire.ValidateFrame(f, wire.FrameContext{PacketType: wire.ZeroRTT, ResetStreamAtEnabled: c.peerAllowsPartialReset(), MaxDatagramFrameSize: c.streams.peerLimits.MaxDatagramFrameSize}, len(payload)) != nil {
			continue
		}
		if ackRides && !bundled {
			continue
		}
		riders := 0
		if space == applicationSpace && !early && item != nil && len(s.queue) > 1 {
			overhead, alone := 1+len(c.peerCID)+4+16, len(payload)
			if payload, riders, err = c.appendRiders(s, payload, overhead, room, !c.baseMTUNeedsValidation, false); err != nil {
				return nil, c.fail(err)
			}
			if size := overhead + len(payload); riders > 0 && (follow == nil || !follow.admitted) && !c.canSendBundled(size, true, now) && !(c.probing(space) && c.budget.CanSend(size)) {
				payload, riders = payload[:alone], 0
			}
		}
		header, err := c.makeHeader(space, pn, len(payload)+16)
		if err != nil {
			return nil, c.fail(err)
		}
		packetLimit := c.basePacketPayloadLimit()
		if space == initialSpace {
			packetLimit = c.initialPacketSize(c.nextHandshakeItem(initialSpace), c.nextHandshakeItem(handshakeSpace), 0)
		}
		if follow != nil && len(header)+len(payload)+16 > follow.room {
			continue
		}
		if len(header)+len(payload)+16 > packetLimit {
			return nil, c.fail(errors.New("quic: frame exceeds initial packetization limit"))
		}
		unpadded := len(header) + len(payload) + 16
		if space == initialSpace {
			if header, payload, err = c.padInitial(payload, pn, packetLimit); err != nil {
				return nil, c.fail(err)
			}
		}
		if (f.Type() == 0x1a || f.Type() == 0x1b) && c.budget.CanSend(1200) {
			payload = append(payload, make([]byte, 1200-len(header)-len(payload)-16)...)
		}
		size := len(header) + len(payload) + 16
		if size > packetLimit {
			return nil, c.fail(errors.New("quic: frame exceeds initial packetization limit"))
		}
		if c.padFullPackets && riders == 0 && space == applicationSpace && !early && wire.InFlightFrame(f) && size < packetLimit && size >= packetLimit-fullPacketSlack {
			payload, size = padFullPacket(payload, size, packetLimit, f)
		}
		if c.batch.open && size > c.batch.segment {
			return c.declineForBatch()
		}
		inFlight := space == initialSpace || wire.InFlightFrame(f)
		probe := c.probing(space) && wire.AckEliciting(f)
		admitted := follow != nil && follow.admitted
		if !admitted && !c.congestion.CanSend(c.recovery.BytesInFlight, size, inFlight, probe) {
			continue
		}
		if inFlight && !admitted {
			delay := c.pacer.DelayFor(now, c.congestion, c.recovery.RTT.Smoothed, size)
			if !probe && delay > 0 {
				at := now.Add(delay)
				if c.pacingAt.IsZero() || at.Before(c.pacingAt) {
					c.pacingAt = at
				}
				continue
			}
		}
		// Only probes may use recovery's headroom beyond maxSentPackets.
		if !c.recovery.CanRecord(recovery.Space(space), inFlight) || inFlight && !probe && c.recovery.Outstanding(recovery.Space(space)) >= maxSentPackets {
			continue
		}
		if !admitted && !c.budget.CanSend(size) {
			continue
		}
		if follow != nil && c.recovery.ECNMarkingAt(recovery.Space(space), now) != follow.ecn {
			continue // one marking covers the datagram
		}
		if c.batch.open && c.recovery.ECNMarkingAt(recovery.Space(space), now) != c.batch.ecn {
			return c.declineForBatch() // one control message marks every segment
		}
		if err := commitPacketNumber(s, c.recovery, pn); err != nil {
			return nil, c.fail(err)
		}
		if space == applicationSpace && !early && !c.batch.open {
			// After the skip above, so a batch opened by this packet holds
			// only numbers that were sent.
			c.recovery.CheckpointBatch()
		}
		if c.config.enableECN {
			c.recovery.EnableECN()
		}
		marking := c.recovery.ECNMarkingAt(recovery.Space(space), now)
		var rest []byte // the packets after this one in the datagram
		var also *ecnCommit
		if space == initialSpace {
			// Built first, as this packet pads the datagram to its full size,
			// which congestion control and pacing have just allowed.
			payload = clone(payload[:unpadded-len(header)-16])
			rest, also, err = c.followers(space, &follower{room: packetLimit - unpadded, admitted: true, ecn: marking}, now)
			if err != nil {
				return nil, err
			}
			if header, payload, err = c.padInitial(payload, pn, packetLimit-len(rest)); err != nil {
				return nil, c.fail(err)
			}
			size = len(header) + len(payload) + 16
			// With no padding left, an ACK alone isn't in flight.
			inFlight = wire.InFlightFrame(f) || size > unpadded
		}
		var out []byte
		if space == applicationSpace && !early {
			out, err = c.sealOrDefer(&c.protection, keys, header, payload, s.nextPN, 0)
		} else {
			out, err = keys.SealIntoScratch(&c.protection, c.sealStorage, header, payload, s.nextPN)
		}
		if err != nil {
			return nil, c.fail(err)
		}
		if inFlight {
			c.pacer.Sent(size)
		}
		if early {
			c.earlySealed++
		} else {
			c.sealed[space]++
		}
		if err = c.budget.Sent(len(out)); err != nil {
			return nil, c.fail(err)
		}
		sent := recovery.SentEvent{Bytes: len(out), Flight: c.recovery.BytesInFlight, AppLimited: c.recovery.AppLimited(), Now: now}
		if err := c.recovery.OnSent(recovery.Space(space), recovery.Packet{ECN: marking, Number: s.nextPN, SentAt: now, Bytes: len(out), AckEliciting: wire.AckEliciting(f), InFlight: inFlight, EarlyData: early}); err != nil {
			return nil, c.fail(err)
		}
		if inFlight {
			c.congestion.OnPacketSent(sent)
			c.recordMetrics(c.recovery.RTT, c.congestion.Window(), c.recovery.BytesInFlight)
		}
		c.lastBaseApplication = space == applicationSpace && !early
		c.lastBaseBatchable = c.lastBaseApplication
		switch f.(type) {
		case wire.PathChallengeFrame, wire.PathResponseFrame:
			c.lastBaseBatchable = false
		}
		_, c.lastBaseDatagram = f.(wire.DatagramFrame)
		_, ackOnly := f.(wire.AckFrame)
		// The ACK an ACK-only packet carries is owed again if a write
		// rejects it, just as a bundled one is.
		c.lastBaseACK, c.lastBaseACKSent, c.lastBaseACKGeneration = bundled || ackOnly, c.applicationKeys.ackSent, c.applicationKeys.generation
		c.datagramECN = marking
		c.datagramECNCommit = ecnCommit{sent: c.recovery, space: recovery.Space(space), number: s.nextPN, also: also}
		if space == applicationSpace && !early {
			c.noteKeyPhaseACK(f)
			if bundled {
				c.noteKeyPhaseACKLargest(0, bundledLargest)
			}
		}
		if c.peerIDs != nil {
			// As on the path engine: only the first use changes the ID.
			if id := c.peerIDs.active[c.peerIDs.current]; !id.used {
				id.used = true
				c.peerIDs.setActive(c.peerIDs.current, id)
			}
		}
		s.sentAny = true
		if probe {
			if space == applicationSpace {
				c.probeAllowance, s.extraProbe = false, c.probeAllowance && s.extraProbe
			} else {
				c.handshakeProbed = true
				c.probeOwed[space] = false
			}
		}
		s.largestSent = s.nextPN
		if item != nil {
			switch item.frame.(type) {
			case wire.DatagramFrame:
				c.unqueue(item.bytes)
				c.pendingDatagrams--
			case wire.PathChallengeFrame:
				c.sentPathChallenge(item.frame.(wire.PathChallengeFrame), len(out), now)
				c.unqueue(item.bytes)
			case wire.PathResponseFrame:
				c.unqueue(item.bytes)
			default:
				if riders == 0 {
					s.sent.set(s.nextPN, item)
				} else {
					s.sent.set(s.nextPN, c.commitRiders(s, riders, func(f wire.Frame) {
						if cid, ok := f.(wire.NewConnectionIDFrame); ok {
							c.localIDs.markSent(cid.Sequence)
						}
					}))
				}
			}
			if cid, ok := item.frame.(wire.NewConnectionIDFrame); ok {
				c.localIDs.markSent(cid.Sequence)
			}
			c.commitStreamPriority(item)
			item.queued = false
			s.queue[0] = nil
			s.queue = s.queue[1:]
			if bundled {
				s.clearACK()
			}
		} else if challenge, ok := f.(wire.PathChallengeFrame); ok {
			c.sentPathChallenge(challenge, len(out), now)
			c.baseMTUChallenge = nil
		} else {
			s.clearACK()
		}
		s.nextPN++
		// A client is done with Initial packets once it sends a Handshake one,
		// but one sharing an Initial's datagram goes out with it. Discarding
		// clears the recovery timer, so this comes before arming it.
		if !c.config.Server && (space == handshakeSpace && (follow == nil || !follow.admitted) || space == initialSpace && c.spaces[handshakeSpace].sentAny) {
			c.discard(initialSpace)
		}
		c.sentIdleActivity(now, wire.AckEliciting(f))
		c.armTimer(now)
		c.sentTotals.emitted(len(out))
		if space == handshakeSpace {
			// Kept to the minimum size: only an application packet sent alone
			// can be rolled back when a write finds its datagram too large.
			next := follower{room: minimumQUICMTU, ecn: marking}
			if follow != nil {
				next = *follow
			}
			next.room -= len(out)
			if follow == nil {
				next.room = c.followerRoom(next.room)
			}
			if rest, also, err = c.followers(space, &next, now); err != nil {
				return nil, err
			}
			c.datagramECN = marking
			c.datagramECNCommit = ecnCommit{sent: c.recovery, space: recovery.Space(space), number: pn, also: also}
		}
		if len(rest) > 0 {
			out = append(out, rest...)
			c.lastBaseApplication, c.lastBaseBatchable, c.lastBaseDatagram, c.lastBaseACK = false, false, false, false
		}
		c.publishStatistics()
		return out, nil
	}
	if ackRides {
		// The frames the ACK was to leave with can't go, or leave it no room.
		c.ackFirst = true
		out, err := c.nextSpacePacket(applicationSpace, follow, now)
		c.ackFirst = false
		return out, err
	}
	return nil, nil
}
func (c *Conn) makeHeader(space int, pn uint64, payloadLen int) ([]byte, error) {
	if space == applicationSpace {
		if c.sendingEarly() {
			return wire.AppendLongHeader(nil, c.originalVersion, wire.ZeroRTT, c.peerCID, c.config.LocalCID, nil, pn, 4, payloadLen)
		}
		first := c.greaseQUICBit(0x43)
		if c.applicationKeys.phase {
			first |= 4
		}
		// The short header has a fixed-size packet number. Allocate its full
		// size once; incremental appends can grow twice for common CID sizes.
		b := make([]byte, 1+len(c.peerCID)+4)
		b[0] = first
		copy(b[1:], c.peerCID)
		binary.BigEndian.PutUint32(b[1+len(c.peerCID):], uint32(pn))
		return b, nil
	}
	var token []byte
	if space == initialSpace {
		token = c.retryToken
	}
	header, err := wire.AppendLongHeader(nil, c.config.Version, packetTypes[space], c.peerCID, c.config.LocalCID, token, pn, 4, payloadLen)
	if err == nil {
		header[0] = c.greaseQUICBit(header[0])
		if payloadLen+4 < 64 && space == initialSpace {
			// Always two bytes for the length, so that padding never changes
			// the header's size (RFC 9000 section 16 allows either).
			at := len(header) - 5
			header = append(header[:at], 0x40, header[at], byte(pn>>24), byte(pn>>16), byte(pn>>8), byte(pn))
		}
	}
	return header, err
}

// QueueProbe schedules up to two outstanding frame items from the earliest
// active space, using fresh packet numbers on transmission. This is an explicit
// loss-test hook, NOT the recovery timer entry point. Network drivers should
// use RecoveryDeadline and HandleTimeout for RFC 9002 timer-driven probing.
func (c *Conn) QueueProbe() error {
	if err := c.check(); err != nil {
		return err
	}
	for space := range c.spaces {
		s := &c.spaces[space]
		if s.discarded {
			continue
		}
		// Select by packet number for deterministic replay (map iteration is random).
		count := 0
		for count < 2 {
			var oldest *sendItem
			pn := ^uint64(0)
			for number, item := range s.sent.all() {
				if number < pn {
					visitSendLeaves(item, func(part *sendItem) bool {
						if !part.queued {
							pn, oldest = number, part
							return true
						}
						return false
					})
				}
			}
			if oldest == nil {
				break
			}
			oldest.queued, oldest.reinjected = true, false // as queuePathProbe
			s.appendQueue(oldest)
			count++
		}
		if count > 0 {
			return nil
		}
	}
	return nil
}

func (c *Conn) issueLocalIDs() error {
	if c.peerParams == nil {
		return nil
	}
	limit := c.peerParams.ActiveConnectionIDLimit
	if c.sendingEarly() {
		// New transport parameters can arrive before application write keys.
		// CID frames emitted in 0-RTT must stay within remembered credit.
		limit = c.streams.peerLimits.ActiveConnectionIDLimit
	}
	frames, err := c.localIDs.issue(limit)
	if err != nil {
		return c.fail(err)
	}
	for _, f := range frames {
		if err := c.enqueue(applicationSpace, f, 64); err != nil {
			return err
		}
	}
	return nil
}

// RotatePeerID uses an unused peer CID on the same path. This is CID rotation,
// not address migration. It becomes available after handshake confirmation.
func (c *Conn) RotatePeerID() error {
	if err := c.check(); err != nil {
		return err
	}
	if !c.confirmed {
		return errors.New("quic: handshake not confirmed")
	}

	destination := &c.spaces[applicationSpace]
	if c.multipath != nil {
		if c.multipath.abandonment(0) != nil {
			return errPathAbandoned
		}
		id, ok := c.survivingPath(^uint64(0))
		if !ok {
			return errNoPathForControl
		}
		destination = c.multipath.path(id).application.space
	}
	if destination.discarded {
		return errNoPathForControl
	}
	// Stage the complete retirement batch. Rejection must leave the connection
	// usable, including its CID manager shared with multipath path zero.
	staged := *c.peerIDs
	staged.active = maps.Clone(staged.active)
	retired, err := staged.rotate()
	if err != nil {
		return err
	}
	if len(retired) > c.availableSendBytes()/16 {
		return ErrSendBuffer
	}
	// Rotation shares the bound on unacknowledged RETIREs; past it, a
	// rotation waits, as for a full queue.
	if c.checkRetirements(0, len(retired), 0) != nil {
		return ErrSendBuffer
	}
	items := make([]*sendItem, 0, len(retired))
	for _, seq := range retired {
		items = append(items, &sendItem{frame: wire.RetireConnectionIDFrame{Sequence: seq}, bytes: 16, queued: true})
	}
	*c.peerIDs = staged
	c.syncPeerCID()
	destination.appendQueue(items...)
	for _, item := range items {
		c.countRetire(item)
	}
	c.queuedBytes += 16 * len(items)
	return nil
}

// HasOutstanding reports queued frames awaiting transmission, plus reliable
// frames awaiting an ACK. DATAGRAM, PATH_CHALLENGE and PATH_RESPONSE frames
// count only until emitted, so this is not a reliable-delivery predicate.
// It does not include an ACK-only packet waiting to be emitted.
func (c *Conn) HasOutstanding() bool { return c.queuedBytes != 0 }

func (c *Conn) CanRotatePeerID() bool {
	if c.check() != nil || !c.confirmed || c.peerIDs == nil {
		return false
	}
	if c.multipath != nil && c.multipath.abandonment(0) != nil {
		return false
	}
	_, ok := c.peerIDs.nextUnused()
	return ok
}

func (c *Conn) Version() wire.Version { return c.config.Version }
func (c *Conn) SupportsDatagrams() bool {
	return c.peerParams != nil && c.peerParams.MaxDatagramFrameSize > 0
}

// Err reports a terminal failure on the serialized connection owner.
func (c *Conn) Err() error { return c.check() }

// AdapterData returns immutable adapter metadata. Call on the connection owner.
func (c *Conn) AdapterData() any { return c.config.AdapterData }

// payloadBuffer returns the scratch a packet's payload is built in, empty. It
// is borrowed only until the packet is sealed.
func (c *Conn) payloadBuffer() []byte {
	if c.payloadScratch == nil {
		c.payloadScratch = new([defaultPathMTUCeiling]byte)
	}
	return c.payloadScratch[:0]
}
