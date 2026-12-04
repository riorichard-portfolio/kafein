package asyncq

import (
	"context"
	"encoding/binary"
	"fmt"
)

func (w *worker[Input]) writeWal(_ context.Context, tasks []walTask[Input]) error {
	if len(tasks) <= 0 {
		return nil
	}
	nextCursor := 0
	lastCursor := len(tasks) - 1
	nextReplyCursor := 0

	for nextCursor <= lastCursor {
		seq := w.nextWSeq.Load()
		if seq >= w.nextRSeq.Load()+w.walSegmentsNum {
			for start := nextReplyCursor; start <= lastCursor; start++ {
				tasks[start].replyErr <- DiskFullErr
			}
			return DiskFullErr
		}

		// write header [offset][len]
		binary.LittleEndian.PutUint64(w.wSegment[:8], seq)

		segmentCap := int(w.walSegmentSize) - 16
		nextSegCursor := 16
		segmentUsed := 0
		for nextCursor <= lastCursor {
			t := tasks[nextCursor]

			if len(t.jsonIn) > segmentCap {
				t.replyErr <- TooLargePayloadErr
			} else if len(t.jsonIn) == 0 {
				t.replyErr <- nil
			} else {
				nextSegmentUsed := segmentUsed + len(t.jsonIn)
				if nextSegmentUsed > segmentCap {
					break
				}
				copy(w.wSegment[nextSegCursor:], t.jsonIn)
				nextSegCursor += len(t.jsonIn)
				segmentUsed = nextSegmentUsed
			}

			nextCursor++
		}
		if segmentUsed == 0 {
			nextReplyCursor = nextCursor
			continue
		}
		binary.LittleEndian.PutUint64(w.wSegment[8:], uint64(segmentUsed))

		offset := int64(seq%w.walSegmentsNum) * int64(w.walSegmentSize)
		_, err := w.dataWALFile.WriteAt(w.wSegment[:nextSegCursor], offset)

		if err != nil {
			osErr := fmt.Errorf("os failure of disk write: %w", err)
			for start := nextReplyCursor; start < nextCursor; start++ {
				byteSize := len(tasks[start].jsonIn)
				if byteSize <= segmentCap && byteSize > 0 {
					tasks[start].replyErr <- osErr
				}
			}

			for start := nextCursor; start <= lastCursor; start++ {
				tasks[start].replyErr <- osErr
			}
			return osErr
		}

		w.nextWSeq.Add(1)

		for nextReplyCursor < nextCursor {
			byteSize := len(tasks[nextReplyCursor].jsonIn)
			if byteSize <= segmentCap && byteSize > 0 {
				tasks[nextReplyCursor].replyErr <- nil
			}
			nextReplyCursor++
		}

		select {
		case w.readerSig <- struct{}{}:
		default:
		}

		select {
		case w.wFsyncSig <- struct{}{}:
		default:
		}
	}
	return nil
}
