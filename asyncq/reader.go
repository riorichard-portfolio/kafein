package asyncq

import (
	"encoding/binary"
	"encoding/json"
	"log"
)

func (w *worker[Input]) readWal(
	flusher func(tasks []Input) error,
) {
	for range w.readerSig {
		for w.nextRSeq.Load() < w.nextWSeq.Load() {
			seq := w.nextRSeq.Load()

			offset := (seq % w.walSegmentsNum) * w.walSegmentSize
			if _, err := w.dataWALFile.ReadAt(w.rSegment, int64(offset)); err != nil {
				log.Printf("wal read error seq %d: %v", seq, err)
				w.nextRSeq.Add(1)
				continue
			}

			walSeq := binary.LittleEndian.Uint64(w.rSegment[0:8])
			payloadLen := binary.LittleEndian.Uint64(w.rSegment[8:16])
			segmentCap := uint64(w.walSegmentSize) - 16

			// seq must match, minimal 2 byte ("{}"), maximal segmentSize - 16
			if seq != walSeq || payloadLen < 2 || payloadLen > segmentCap {
				log.Printf("invalid segment seq %d (got seq=%d, payloadLen=%d)", seq, walSeq, payloadLen)
				w.nextRSeq.Add(1)
				continue
			}

			w.reader.Reset(w.rSegment[16 : 16+payloadLen])
			dec := json.NewDecoder(w.reader)
			w.decodedWal = w.decodedWal[:0]

			var decodeErr error
			for dec.More() {
				var item Input
				if err := dec.Decode(&item); err != nil {
					decodeErr = err
					break
				}
				w.decodedWal = append(w.decodedWal, item)
			}

			if decodeErr != nil {
				log.Printf("json decode error seq %d: %v", seq, decodeErr)
				w.nextRSeq.Add(1)
				continue
			}

			if len(w.decodedWal) > 0 {
				flusher(w.decodedWal)
				go func(currentSeq uint64) {
					seqwOffset := uint16(currentSeq%uint64(w.seqSegmentsNum)) * uint16(w.seqSegmentSize)
					var buf [8]byte
					binary.LittleEndian.PutUint64(buf[:], currentSeq)
					_, err := w.readSeqFile.WriteAt(buf[:], int64(seqwOffset))
					if err != nil {
						log.Printf("wal write seq error seq %d: %v", currentSeq, err)
						return
					}
					w.triggerRFSync()
				}(seq)
			}

			w.nextRSeq.Add(1)
			continue
		}
	}
}
