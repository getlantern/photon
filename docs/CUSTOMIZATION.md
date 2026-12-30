# Wire customization: design

Status: agreed design, **deferred**. On 2026-11-28 the owner set the order: first make photon a feature-complete QUIC implementation that leads on throughput, memory and CPU, with multipath and connection migration; then build this layer. The TLS seam (§9.1) is already in main (#48).

photon's goal is a standalone QUIC library that is at least as good as quic-go, and also built to be customized by the circumvention community, Lantern among them. This note designs the customization layer.

The requirement is **as much flexibility as possible, driven by configuration rather than shipped code**:
- A new parrot of a browser release should be data.
- So should a new evasion strategy, or a per-censor tweak.
- None of these should need a client release.

## 1. Requirements

These are drawn from what circumvention work needs today, with the evidence for each.

| # | Requirement | Evidence |
|---|---|---|
| R1 | **The client's Initial flight indistinguishable from a target browser's** (§1.1): the ClientHello, transport parameters and their order, GREASE, connection ID lengths, packet numbers and their lengths, token shape, how CRYPTO is cut and which datagram carries which range, PADDING placement, datagram sizes | Jackson Sippe's 2026 uQUIC work (`refraction-networking/uquic`, `QUICSpec`). Real Chrome sends the ClientHello's *tail* in its first Initial datagram, and varies cut points per connection within a fixed structure. Fingerprinters (`clienthellod`, `pyquicfp`, `retina-quic-fp`) are held to a shared corpus by `quic-fingerprint-conformance` |
| R2 | **A deliberately anomalous Initial** to break censors' parsers | CircumVolve (CCS '26) Table 3: a decoy CRYPTO frame at a high offset, an ACK frame before CRYPTO, dual ClientHellos, `xn--` hex SNI, reserved bits `11`, a split ClientHello. USENIX Security '25: the GFW doesn't reassemble across datagrams or CRYPTO frames |
| R3 | **Per-censor choice**, since what beats one censor fails against another | FOCI '26: Russia's TSPU blocks QUICv1 but not v2, and a PING/PADDING-before-CRYPTO layout that beats the GFW fails there. Pakistan reassembles split ClientHellos, China doesn't (CircumVolve §4.3) |
| R4 | **Datagram-level shaping**: preludes, headers, keystreams, padding, fragmentation, so QUIC doesn't look like QUIC at all | glamour (`getlantern/glamour`) and its versioned JSON spec. The GFW exempts a flow after a non-QUIC first datagram, and inspects only flows whose source port is at most the destination port |
| R5 | **Server behaviour under the client's control**: never answer probes with Version Negotiation or stateless resets on shaped listeners, and accept the anomalies R2 sends | glamour DESIGN §8.2, §15 q6 (needs a sing-quic patch today). CircumVolve: Google's servers reject the ACK-before-CRYPTO Initial, Cloudflare's accept it |
| R6 | **Shaping must not cost the server's batched I/O**, and must never be silently bypassed | glamour DESIGN §9: in the quic-go fork, a wrapper that exposes `syscall.Conn` gets its packets sent unshaped, and wrapping costs about 40% of loopback throughput through lost `recvmmsg`/GSO |
| R7 | **Change everything at runtime**: profiles delivered through config (lantern-cloud's `/config-new`), identified by hash for the bandit, and gated by a capability level | glamour DESIGN §8.3–8.4, §14 |

### 1.1 What "identical" means

A new connection can't be byte-identical to a capture. Some bytes must differ on every connection, and a browser's own connections differ from each other in exactly these:
- the ClientHello random and key shares;
- GREASE draws: cipher, extension, group and transport-parameter IDs and values;
- connection IDs, the token's random tail, and PSK identities and binders;
- AEAD output and header protection.

"Identical" therefore means two things:
- **Structure:** every byte outside those fields matches the target.
- **Distribution:** each per-connection field is drawn as the target draws it, with the same lengths and the same GREASE value set.

The conformance check (§2, principle 5) compares structure byte for byte after normalizing those fields, plus their lengths and positions. It doesn't rely on fingerprint hashes alone: equal fingerprints only show that the fields a fingerprinter extracts agree.

## 2. Principles

1. **Data first.** Anything a profile can say as data, it says as data. Code is the exception: a sandboxed module delivered as config (§6) before a Go interface (§7).
2. **Fail closed.** A profile that fails to compile yields a dead dialer or listener. photon never silently falls back to its default wire image, since the default *is* a fingerprint. This is glamour's rule.
3. **Everything observable is reachable.** If a fingerprinter can see it, a profile can set it. A gap is a bug, tracked like uQUIC's "Feature Gap" commits.
4. **Explainable.** A compiled profile reports exactly what it will send: canonical transport-parameter IDs, a fingerprint in clienthellod's format, the datagram plan, and its capability level. You can check a profile against a target before dialing.
5. **Tested against fingerprinters.** CI dials loopback with each built-in profile, fingerprints the captured Initials with `clienthellod`, and compares them with the `quic-fingerprint-conformance` goldens. Mimicry is verified on every commit.
6. **Independent implementation.** The concepts come from uQUIC (absolute CRYPTO ranges addressed from either end, suppress-then-shuffle for transport parameters, GREASE canonicalized to ID 27, per-connection draws inside a fixed structure), but no uQUIC code is copied. uTLS is used only behind an interface, in a separate module, so the root module doesn't depend on it.
7. **Correct by default.** A profile can say "auto" for any value that must match the connection, such as `initial_source_connection_id` or the real SCID length, so a captured parrot can't break the handshake.

## 3. Layers

```
 config (JSON, versioned, hashed)                         code (last resort)
 ─────────────────────────────────────────────────────────────────────────────
 L1 Initial profile   L2 behaviour      L3 wire shaping     L4 module      L5 Go hooks
 (what QUIC sends)    (how it reacts)   (datagram framing)  (WASM, config) (interfaces)
        │                   │                  │                 │              │
        └──────── compiled once into an immutable Program ───────┴──────────────┘
                                   │
            photon engine: TLS seam · Initial packer · endpoint policy · I/O hook
```

One JSON document holds all three data layers. `photon.CompileProfile(json)` returns a `*Program`, and `Config.Profile` (client) or `Transport.Profile` (listener) takes it. Compilation does all validation and allocation up front, so nothing per packet parses JSON, as in glamour.

### 3.1 The document

```jsonc
{
  "photon_profile": 1,              // major version; clients reject others
  "name": "chrome-146-ipv4",
  "level": 1,                       // capability level this profile needs (§8)
  "initial": { ... },               // L1
  "tls": { ... },                   // L1: the ClientHello
  "transport_parameters": { ... },  // L1
  "behaviour": { ... },             // L2
  "shaping": { ... },               // L3: a glamour spec, verbatim
  "module": { ... },                // L4: optional
  "expect": { "fingerprint": "…" }  // optional: compile fails if the result differs
}
```

Parsing is strict: unknown or duplicate keys are errors. A profile's identity is the SHA-256 of its canonical JSON, which is also the bandit arm ID. Fields are only added within a major version.

## 4. L1: the Initial profile

### 4.1 `tls`: the ClientHello

Exactly one source:

| `source` | Meaning |
|---|---|
| `"go"` | Go's `crypto/tls`, today's behaviour |
| `{"raw": "<hex>"}` | A captured ClientHello, replayed field for field. photon parses it, extension 57 included (§4.3), and regenerates per-connection values: random, key shares, GREASE values (§1.1) |
| `{"json": {...}}` | tlsfingerprint.io-style JSON, as uTLS reads |
| `{"builtin": "chrome-146"}` | A named profile shipped with photon. It is itself just a raw or JSON profile in `profiles/` |

**Resumption.** A capture whose ClientHello carries `pre_shared_key` was a resumed connection, and its binder needs that session's secret, which no capture holds. So photon imports such a capture as the profile's *resumed* variant. That variant is used only when the client holds a real session ticket for the server, and its identity and binder are computed from that ticket, as a browser would. A first connection uses the non-PSK variant: the same profile without `pre_shared_key` and `early_data`. That's also what the browser sends when it has no ticket, so a capture should come in both forms. A profile with only a resumed variant fails to compile. Captures without PSK work as they are.

`raw` and `json` need a TLS stack that can emit an arbitrary ClientHello. That is uTLS's `UQUICConn`, behind the TLS seam (§9.1), in a separate module (`photon/tls/utls`). A profile whose source needs that module fails to compile in a build without it (fail closed).

`sni` transforms apply to whichever source:
- `{"encode": "xn-hex"}`: CircumVolve's hex-with-`xn--` form, with the real host carried in HTTP/3's `:authority`.
- `{"omit": true}`
- `{"value": "cover.example"}`: with ECH, the outer SNI.

### 4.2 `initial`: header and flight

```jsonc
"initial": {
  "version": "v1",                    // v1 | v2 | a hex value for VN-probe strategies
  "dcid_len": 8, "scid_len": 0,       // "auto" = the engine's choice
  "pn_start": 1,                      // Chrome starts at 1
  "pn_len": [1, 1, 2],                // per Initial packet, last repeats; never widened
  "token": { "len": 0 } | { "prefix": "00", "len": 71 } | { "hex": "…" },
  "reserved_bits": 0,                 // 0-3; set before header protection
  "fixed_bit": "set" | "grease",
  "trailing_udp_padding_to": 0,       // Firefox: zeros after the packet, outside it
  "flight": [                         // one entry per Initial datagram
    { "packet_size": 1250,
      "frames": [
        { "crypto": { "from": -400 } },          // absolute range; negative = from the end
        { "padding": { "len": { "uniform": [0, 40] } } },
        { "ping": {} },
        { "crypto": { "from": 0, "len": 300 } }
      ],
      "shuffle": true },              // per connection: frame order within the datagram
    { "packet_size": 1250, "frames": [ { "crypto": { "rest": true } } ] }
  ],
  "decoys": [                         // R2: frames a fingerprinter or censor sees, the server ignores
    { "datagram": 0, "at": "first",
      "frame": { "crypto": { "offset": 60000, "content": { "random": 64 } } } },
    { "datagram": 0, "at": "first", "frame": { "ack": "empty" } },
    { "datagram": 0, "at": "before_crypto",
      "frame": { "crypto": { "offset": { "after_end": { "reserve": 16384, "gap": { "uniform": [1, 512] } } }, "content": "clienthello_without_sni" } } }
  ],
  "coalesce": ["initial"]             // later: ["initial", "0rtt"]
}
```

- **Frame kinds:** `crypto` (an absolute range, or `rest`), `padding`, `ping`, `ack` (`empty` or explicit ranges), and `raw` (hex bytes for any frame type). `raw` goes beyond uQUIC's three frame kinds.
- **Distributions everywhere a number goes:** fixed values, `uniform`, weighted `choice` and clamped `normal`, with `resample` per packet or per connection. This is glamour's vocabulary, so the bandit's mutation tooling works unchanged.
- **Cuts:** a `crypto` frame may have a `cut: {...}` distribution, so a fixed range is split into a random number of frames per connection. That's the "fixed structure, varying cut points" real clients show.
- **Rejected at compile time:** ranges that leave the CRYPTO stream uncovered, budgets that don't fit `packet_size`, and a `pn_len` too short for `pn_start` (uQUIC's November finding).
- **Decoys only for strategies, never for a browser parrot.** Their effect on servers is listed in §5.2.
- **A decoy may never overlap the real CRYPTO stream.** The server's TLS consumes contiguous CRYPTO bytes as soon as they arrive, so it can't later choose between two versions of offset 0. A decoy at an overlapping offset would either be a CRYPTO conflict, which is fatal on a compliant server, photon included, or split the client's and server's transcripts. So a decoy ClientHello (CircumVolve's "dual ClientHellos") goes at `after_end` with a gap of at least one byte past the real ClientHello's end. The gap is load-bearing:
- A decoy that starts exactly at the end would be contiguous, so the reassembler would hand it to TLS with the real bytes (`reassembler.pop` drains everything contiguous).
- A client's Initial CRYPTO stream carries only its ClientHello, with one exception. After a HelloRetryRequest, the second ClientHello continues at the next Initial CRYPTO offset (`internal/handshake/tls.go`, `QUICWriteData`), so it would run into the gap. So the decoy also sits `reserve` bytes further out (default 16 KiB, past any second ClientHello photon sends), and the client checks when it writes a second ClientHello. If that ClientHello would reach the decoy's offset, the connection fails closed before sending it, rather than delivering decoy bytes to the server's TLS or colliding with them.

A censor that parses frames in order sees the decoy, while the server buffers it past the gap and never hands it to TLS. A decoy whose offset could overlap the real stream or touch its end is rejected at compile time.

### 4.3 `transport_parameters`

```jsonc
"transport_parameters": {
  "order": "listed" | "shuffle",
  "params": [
    { "id": "initial_max_data", "value": "auto" },           // the engine's real value
    { "id": "max_idle_timeout", "value": 30000 },             // fixed value, typed
    { "id": "initial_source_connection_id", "value": "auto" },
    { "id": "grease", "len": { "uniform": [0, 16] } },        // GREASE ID drawn per connection
    { "id": "0x3127", "value": { "uniform": [10000, 50000] } },
    { "id": "0x2ab2", "value": "" },                         // raw: hex
    { "id": "version_information", "value": { "chosen": "auto", "available": ["auto", "grease"] } }
  ],
  "suppress": ["grease"]
}
```

`from_clienthello: true` takes the list, order and values straight from a `tls.raw` capture. **No Go library can do this today:** uTLS can't parse extension 57 from raw bytes or JSON, and every uQUIC parrot is Go code. photon parses extension 57 itself, maps each parameter onto its engine's limits, and keeps `auto` for anything that must match the connection.

`photon profile explain` reports the canonical ID list (GREASE folded to 27, sorted), so a profile can be checked against a fingerprint before dialing. The engine enforces the semantic values it advertises (windows, idle timeout, connection ID limit). A profile can choose a value; it can't make photon lie about one.

### 4.4 Importing captures

`photon profile from-pcap chrome.pcap --name chrome-146` reads a capture's first Initial flight and writes a profile:
- the ClientHello as `tls.raw`;
- `transport_parameters.from_clienthello`;
- the header fields;
- the observed flight layout as absolute ranges.

With several captures, structure that differs between them (cut points, frame order, PADDING position) becomes distributions. That's the pipeline Jackson's generated parrots imply, as a tool rather than code in the library. Making a new browser parrot is then: capture, import, check with `explain` and clienthellod, ship as config.

## 5. L2: behaviour

```jsonc
"behaviour": {
  "client": {
    "source_ports": [1024, 2048],          // GFW: inspects only src ≤ dst (§5.0)
    "initial_gap_ms": 0,                   // delay between Initial datagrams
    "version_fallback": ["v2", "v1"]
  },
  "server": {
    "version_negotiation": "off",          // off | on
    "stateless_reset": "off",
    "retry": "off" | "always" | { "under_load": 1000 },
    "accept": {                            // §5.2
      "reserved_bits": true,
      "client_initial_ack": true,
      "crypto_window": 65536
    }
  }
}
```

### 5.0 Source ports

`source_ports` can be honoured only where photon binds the socket:
- **`DialAddr`** binds a random port from the allowed range, retrying on collisions within a bound.
- **`Transport.Dial`** uses a socket that is already bound and shared with other connections (`transport_dial.go`: per-dial local-address settings don't apply). So it checks the Transport's existing port against the profile and fails closed if the port is outside the allowed range. An application that needs per-connection ports there gives each one its own Transport.

### 5.1 Answering probes

A shaped listener should answer nothing it doesn't have to:
- **Version Negotiation:** `ServerEndpoint.negotiateVersion` already honours `DisableVersionNegotiationPackets`.
- **Stateless reset:** `resetUnknown` is sent only when `StatelessResetKey` is set.

Both become profile switches, so an operator doesn't need a separate flag. That covers glamour's open question q6 without patching sing-quic.

### 5.2 Leniency

Each anomaly in §4.2's `decoys` needs the server to accept it. photon's current behaviour, which the profile switches change:

| Anomaly | photon today (main) | Under `accept` |
|---|---|---|
| Reserved bits set | `ErrReservedBits` after AEAD (`internal/packet/protection.go`) | Ignored on client Initials |
| ACK frame in a client Initial | The frame type is allowed, but an ACK of a packet the server never sent fails with `recovery.ErrACK` | An ACK acknowledging nothing the server sent is ignored |
| CRYPTO decoy at a high offset | Accepted within a 64 KiB window, fatal past it (`ErrCryptoBuffer`) | `crypto_window` sets the bound, and a decoy beyond it is dropped rather than fatal |
| A decoy ClientHello past the real one's end | Bytes past an unfilled gap stay buffered and never reach TLS, because the reassembler only hands TLS contiguous bytes. `CryptoWindow` (64 KiB) bounds how far past the next undelivered byte any byte may lie, gaps included, so the decoy's end must be within 64 KiB of the real ClientHello's start | Nothing more needed, given §4.2's gap and its HelloRetryRequest reserve. `crypto_window` must cover the decoy's offset and length, reserve included. A decoy that overlaps or touches the real stream can't be accepted (§4.2) |

Leniency is off by default and per listener, so standards-strict deployments keep today's behaviour.

## 6. L3 and L4: shaping and modules

**L3, `shaping`, is a glamour spec, embedded verbatim.** photon doesn't reinvent glamour's preludes, framing stages, ciphers, distributions or masquerade. It provides the hook glamour lacks on quic-go (§9.3), and passes the spec to a `Shaper` registered by the glamour module, so photon's root module doesn't depend on glamour. Its `transport` section overlaps with L1 and L2 (`versions`, `initial_packet_size`, `chrome_parrot`). When both are set, the photon profile wins, and `explain` says so.

**L4, `module`, is the escape hatch for what data can't express.** It is a WebAssembly module, delivered as config (inline bytes or a hash-addressed URL), that implements one or both of:
- `build_flight(clienthello, budgets) → datagrams`: the Initial flight builder;
- `transform(datagram, direction) → datagram(s)`: a per-datagram transform.

It runs in a pure-Go WASM runtime (e.g. wazero) with no imports beyond a seeded PRNG and a clock, a fuel limit per call, and a memory cap. This follows the WATER design (Chi, Wang, Halderman, Wustrow, Wampler; FOCI '24) from the same research community. It's also how a CircumVolve-discovered strategy could ship without a release: CircumVolve's output is a program that builds an Initial, and compiled to WASM it becomes a `build_flight` module. The module is optional at build time: a profile that uses one fails to compile in a build without the runtime.

## 7. L5: Go hooks

These are for programs linking photon directly, and they're what L1–L4 compile onto:

```go
type FlightBuilder interface {   // L1's flight plan and decoys, or a module's
    BuildFlight(clientHello []byte, budgets []InitialBudget, rng *rand.Rand) ([]InitialDatagram, error)
}
type PacketTransformer interface { // L3 and L4 transform; batch-shaped (§9.3)
    Encode(dst [][]byte, src [][]byte, segSize int, peer netip.AddrPort) (out [][]byte, outSeg int, err error)
    Decode(in [][]byte, peers []netip.AddrPort) (out []Decoded, err error)
}
type Decoded struct {
    Data      []byte
    Peer      netip.AddrPort
    WireBytes int // bytes received on the wire that this datagram accounts for
}
type TLSClient interface { /* §9.1 */ }
```

`Decode` returns its own batch, because one received datagram may carry several QUIC datagrams (an unwrapped container) and fragment reassembly turns several into one.

Anti-amplification credit must count wire bytes, not the decoded QUIC bytes the engine credits today (`HandleDatagramECN` credits `len(data)`). So each `Decoded` carries `WireBytes`, and the engine credits that instead. Every received byte is credited at most once:
- A reassembled datagram carries the sum of its fragments.
- A container's bytes are split across the datagrams it yields, in proportion to their decoded sizes, rounded so the shares sum to the container's wire bytes exactly. Every yielded datagram has the container's peer address, so all the credit stays with that address even when the datagrams belong to several connections.
- Bytes a transform consumes without yielding anything, such as a prelude, a lost fragment or a discarded probe, are credited to no connection.

That last rule only ever lowers the budget, which is the safe direction for amplification. Buffered fragments carry their counts with them through reassembly and forwarding. `MaxOverhead()` and `MaxExpansion()` on the transformer let the engine account for shaped sizes before it commits a send (§9.3).

## 8. Delivery, identity and levels

- Profiles travel as JSON in the existing config channel. For Lantern, that's a `photon_profile` key in a track's `protocol_opts`, alongside glamour's `shaping`, delivered by `/config-new`.
- **Capability level.** A client advertises `photon_profile_v1.N`. Each feature has a level, and a profile's level is the highest its features need. The cloud assigns a track only to clients at or above it. Adding a feature raises N without breaking older profiles. This is glamour's level model, on purpose.
- **Bandit.** The profile hash is the arm ID, and mutations are JSON-pointer edits within curated domains, as glamour does.

## 9. Engine changes

These are the places photon hard-codes its wire image today (survey of main, 2026-11-28).

### 9.1 TLS seam (phase 1)

- **Today:** `internal/handshake.TLS` wraps `*tls.QUICConn`, built in one place: `newTLSWithEarlyData`. The transport layer touches only the wrapper.
- **Change:** define photon's own `QUICTLS` interface with `Start`, `HandleData`, `NextEvent`, `SetTransportParameters`, `SendSessionTicket`, `StoreSession`, `ConnectionState` and `Close`, plus small event, level and suite types. `crypto/tls` gets an adapter in the root module, and uTLS's `UQUICConn`, which matches almost one-to-one, gets one in `photon/tls/utls`.
- **Caveat:** the public API exposes `*tls.Config` and `tls.ConnectionState`, so those stay standard-library types. A uTLS session maps its state onto them.

### 9.2 Initial packer (phase 1)

| Hard-coded today | Change |
|---|---|
| CRYPTO cut into frames that fill a 1200-byte packet beside an ACK (`cryptoChunk` in `internal/transport/coalesce.go`) | A `FlightBuilder` cuts the client's first flight. Later flights and servers keep the current cutter |
| One frame per Initial and Handshake packet, with any ACK before it, PADDING always last (`nextSpacePacket`) | Each packet may hold several frames, ordered as the plan says. PADDING is placed by the plan |
| 4-byte packet numbers always | The plan sets per-packet lengths, validated against RFC 9000 §17.1 |
| Initial packet numbers start at 0, and `recovery.Sent.OnSent` requires contiguous numbering from 0 | The plan sets the starting number. The Initial space's send counter *and* its recovery ledger both start there, the numbers below it are recorded as never sent, and an ACK of any of them is rejected as an ACK of an unsent packet |
| 8-byte client DCID (`dialAttempt`) | The plan sets the length |
| Transport parameters in a fixed order, no GREASE (`TransportParameters.Marshal`) | The order comes from the profile's list. GREASE and raw parameters are added |
| Coalescing of Initial, Handshake and 1-RTT, but never 0-RTT, and at most one packet of each (`internal/transport/coalesce.go`) | Initial-only first; then Initial + 0-RTT, as browsers send it |

Retransmission keeps working. A PTO probe or lost Initial is resent through the same plan, re-cut by its CRYPTO-range rules, rather than falling back to the default cutter. Otherwise the retransmission would reveal the library.

### 9.3 I/O hook and batching (phases 2 and 5)

- **Today:** photon has **no batched I/O**. There's no `recvmmsg`, `sendmmsg` or GSO, and each datagram is its own syscall. That's both a server-performance gap against quic-go and a chance to design the hook correctly from the start.
- **Choke points:** every outgoing QUIC datagram passes `UDPServer.writeOutbound` or `writeForeignDatagram` (forwarded routes), and every incoming one passes `readSocket` before `receivedUDP`.
- **A profile owns its socket.** A shaped datagram can't be recognised as profile traffic before it's decoded, so the profile is a property of the socket, not of a connection on a shared one:
  - `DialAddr` with a profile owns its socket.
  - A `Transport` takes a profile at construction. Every connection and listener on it then uses that profile, and its raw APIs (`WriteTo`, `ReadNonQUICPacket`) are unavailable, returning an error.
  - Transports without a profile keep today's raw, byte-for-byte behaviour, unchanged.
- **Receive failures drop.** On a profile-owned socket, `Decode` runs on every datagram. A datagram it can't decode is dropped and credited to nobody, as an undecryptable QUIC packet is, so a probe never reaches the QUIC parser.
- **No bypass.** A test asserts that every write on a profile-owned socket passes the transformer.
- **Accounting before commit.** `NextDatagram` commits a send when it returns: it consumes packet numbers and anti-amplification credit (`connection.go`). So the packer asks the transformer for the shaped size of what it's about to commit and charges *that* against the amplification budget and congestion window. It shrinks the QUIC packet if the shaped result wouldn't fit. Glamour's specs give a fixed overhead or a bounded size distribution, so the bound is known before sealing.
- **Fail closed on transform errors.** A transform that fails on a committed packet drops it, and the packet is treated as lost, so recovery retransmits through the same transform. Repeated failures close the connection rather than ever sending unshaped bytes. A short write of shaped output counts as a failed send.
- **Phase 2:** the `PacketTransformer` runs at those points, with the accounting above. A test asserts that no profile-owned path writes to a socket around it, which covers glamour's §9.2 trap.
- **Phase 5:** batched reads and GSO writes are added *under* the hook. The transformer is already batch-shaped: fixed-overhead transforms keep GSO, variable-size ones fall back to `sendmmsg`, as glamour §9.3 proposes for quic-go. Shaped listeners then cost a transform rather than a syscall regime.

### 9.4 Endpoint policy (phase 2)

- **Version Negotiation:** `negotiateVersion` already honours a flag. Expose it as a profile switch.
- **Stateless resets:** `resetUnknown` already depends on a key. Expose it as a profile switch.
- **Retry:** `AdmitInitialECN` decides per unverified Initial whether to send a Retry, consulting `VerifySourceAddress`; `ListenAddr`'s listeners retry only once half their connections are in use (`RetryWhenBusy`). Expose that as the `under_load` policy, with its threshold.
- **Leniency:** §5.2's checks.

## 10. Phases

| Phase | Delivers | Verified by |
|---|---|---|
| 1 | TLS seam (§9.1); Initial packer controls (§9.2); `transport_parameters` with GREASE and order; `CompileProfile` and `explain`; built-in Chrome and Firefox profiles; clienthellod conformance in CI | Byte-for-byte fingerprint equality with the conformance corpus; the existing interop suite unchanged with no profile set |
| 2 | Packet-transform hook and glamour adapter (§9.3); behaviour switches and leniency (§5); the CircumVolve and USENIX '25 strategies as built-in decoy profiles | Each strategy's Initial checked against the paper's description; glamour's interop suite against photon |
| 3 | `tls.raw` and `transport_parameters.from_clienthello` (extension 57 parsing); `profile from-pcap` | A pcap's re-import reproduces the capture's fingerprint |
| 4 | WASM modules (§6) | A module reproduces a built-in profile's flight exactly; fuel and memory limits tested |
| 5 | Batched reads and GSO under the hook | Shaped and unshaped loopback throughput against quic-go and glamour's §13 numbers |

## 11. Open questions for review

Each has a default that phase 1 assumes unless review decides otherwise.

1. **uTLS module.** A separate Go module (`photon/tls/utls`) keeps the root dependency-free, but means two versions to keep in step. Alternatively it could be a build tag in the root module. *Default: a separate module, as `interop/` already is.*
2. **glamour's place.** photon embeds a glamour spec and calls a registered shaper, but the adapter could live in glamour or in a photon contrib module. Should glamour's `transport` section eventually defer to photon profiles entirely? *Default: the adapter lives in glamour, which already owns its spec; photon defines only the interface.*
3. **WASM runtime.** wazero is pure Go and dependency-free, but adds about 3 MB to binaries that use it. Is that acceptable on mobile, or should modules be server-side and desktop only at first? *Default: decided at phase 4; nothing earlier depends on it.*
4. **A shared profile format with uQUIC.** uQUIC's parrots are Go code. Proposing this JSON format upstream, perhaps with Jackson, would let one parrot run on both stacks and on the fingerprinters' corpus. Worth raising with them? *Default: yes, once phase 1's format has run against the conformance corpus.*
5. **Server-side mimicry.** This design shapes the client's Initial. A server's Initial and Handshake (its transport parameters, certificate chain size, coalescing) are also fingerprintable when a censor probes. Is that in scope for phase 2, or later? *Default: later; phases 1–2 shape the client's first flight and the server's answers to probes.*
6. **Post-handshake traffic.** Packet sizes, ACK frequency and timing after the handshake are left to L3 shaping and congestion control. Should profiles also set ACK frequency and packet sizing for 1-RTT, as a browser's HTTP/3 stack shows? *Default: later.*

## References

- J. Sippe et al., `refraction-networking/uquic` (QUICSpec, flight builders, 2026) and `quic-fingerprint-conformance`; `refraction-networking/utls`; `refraction-networking/clienthellod`.
- A. Zohaib, J. Sippe, J. Sheffey, M. Wu, E. Wustrow, A. Houmansadr. *CircumVolve: Automated Discovery of Censorship Evasion Strategies Using Large Language Models.* ACM CCS 2026, §4.3 and Table 3.
- A. Zohaib, Q. Zao, J. Sippe, A. Alaraj, A. Houmansadr, Z. Durumeric, E. Wustrow. *Exposing and Circumventing SNI-based QUIC Censorship of the Great Firewall of China.* USENIX Security 2025.
- N. Heitmann, N. Niere, F. G. Lange, J. Somorovsky. *On Russia's Early Introduction of QUIC SNI Censorship.* FOCI 2026.
- E. Chi, G. Wang, J. A. Halderman, E. Wustrow, J. Wampler. *Just add WATER: WebAssembly-based Circumvention Transports.* FOCI 2024.
- `getlantern/glamour` DESIGN.md: §2–3 (spec), §4.7 (GFW and TSPU), §8 (delivery and levels), §9 (batching), §15 (open questions).
