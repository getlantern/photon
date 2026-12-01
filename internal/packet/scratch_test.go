package packet

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/getlantern/photon/internal/wire"
)

// One Scratch reused across many packets, sealing and opening in turn,
// gives exactly what fresh scratch gives, for every suite: ChaCha20's header
// protection XORs into the mask, so leftovers from a previous packet would
// corrupt it.
func TestScratchReuse(t *testing.T) {
	for _, suite := range []uint16{tls.TLS_AES_128_GCM_SHA256, tls.TLS_AES_256_GCM_SHA384, tls.TLS_CHACHA20_POLY1305_SHA256} {
		t.Run(fmt.Sprintf("%x", suite), func(t *testing.T) {
			h, _, _ := suiteParams(suite)
			k, err := TrafficKeys(wire.Version1, suite, bytes.Repeat([]byte{0x29}, h().Size()))
			if err != nil {
				t.Fatal(err)
			}
			var scratch Scratch
			dst := make([]byte, 0, 2048)
			decode := make([]byte, 2048)
			for pn := uint64(0); pn < 64; pn++ {
				header := binary.BigEndian.AppendUint32([]byte{0x43}, uint32(pn))
				payload := bytes.Repeat([]byte{byte(pn)}, 40+int(pn))
				pathID := uint32(pn % 3)
				want, err := k.SealPath(header, payload, pn, pathID)
				if err != nil {
					t.Fatal(err)
				}
				var got []byte
				if pathID == 0 {
					got, err = k.SealIntoScratch(&scratch, dst, header, payload, pn)
				} else {
					got, err = k.SealPathIntoScratch(&scratch, dst, header, payload, pn, pathID)
				}
				if err != nil || !bytes.Equal(got, want) {
					t.Fatal("packet", pn, "sealed differently with reused scratch", err)
				}
				var gotHeader, gotPayload []byte
				var gotPN uint64
				if pathID == 0 {
					gotHeader, gotPayload, gotPN, err = k.OpenIntoScratch(&scratch, decode, got, 1, pn)
				} else {
					gotHeader, gotPayload, gotPN, err = k.OpenPathIntoScratch(&scratch, decode, got, 1, pn, pathID)
				}
				if err != nil || gotPN != pn || !bytes.Equal(gotHeader, header) || !bytes.Equal(gotPayload, payload) {
					t.Fatal("packet", pn, "opened wrongly with reused scratch", err)
				}
			}
		})
	}
}
