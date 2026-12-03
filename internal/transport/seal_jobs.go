package transport

import "github.com/getlantern/photon/internal/packet"

// A seal job is a batch packet built unsealed for the socket writer to seal
// (docs/SEAL_OFFLOAD.md): only the owner can decide what a packet holds, but
// sealing it is a pure function of its bytes, number, path and keys, and
// packet.Keys never changes once made.
type sealJob struct {
	keys            *packet.Keys
	offset          int // in the batch
	header, payload int // lengths; the tag follows the payload
	pn              uint64
	pathID          uint32
}

// sealOrDefer seals a packet into c.sealStorage as the owner always has, or,
// in a batch whose further packets the writer seals, lays it out unsealed
// with room for the tag and records how to seal it. The checks a seal makes
// run now either way, so a deferred seal can't fail.
func (c *Conn) sealOrDefer(scratch *packet.Scratch, keys *packet.Keys, header, payload []byte, pn uint64, pathID uint32) ([]byte, error) {
	size := len(header) + len(payload) + keys.Overhead()
	if !c.batch.open || !c.batch.deferSeal || cap(c.sealStorage) < size || header[0]&0x80 != 0 {
		if pathID == 0 {
			return keys.SealIntoScratch(scratch, c.sealStorage, header, payload, pn)
		}
		return keys.SealPathIntoScratch(scratch, c.sealStorage, header, payload, pn, pathID)
	}
	if err := keys.CheckSeal(header, payload, pn); err != nil {
		return nil, err
	}
	out := append(c.sealStorage[:0], header...)
	out = append(out, payload...)
	out = out[:size] // the tag's room: sealing writes it
	c.batch.job = sealJob{keys: keys, header: len(header), payload: len(payload), pn: pn, pathID: pathID}
	c.batch.jobReady = true
	return out, nil
}

// sealJobs seals jobs' packets in place in batch.
func sealJobs(scratch *packet.Scratch, batch []byte, jobs []sealJob) error {
	for _, j := range jobs {
		end := j.offset + j.header + j.payload + j.keys.Overhead()
		packetBytes := batch[j.offset:end:end]
		if _, err := j.keys.SealPathIntoScratch(scratch, packetBytes, packetBytes[:j.header], packetBytes[j.header:j.header+j.payload], j.pn, j.pathID); err != nil {
			return err
		}
	}
	return nil
}
