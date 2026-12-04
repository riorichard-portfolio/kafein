package asyncq

import (
	"encoding/binary"
	"fmt"
)

// recover wal seq return min & max sequence written from wal , if 0 0 means not found, always start from 1
func (w *worker[Input]) recoverWalSeq() (uint64, uint64) {
	info, err := w.dataWALFile.Stat()
	if err != nil {
		panic(fmt.Errorf("failed get wal file stats: %w", err))
	}
	expectedWalSize := int64(w.walSegmentsNum) * int64(w.walSegmentSize)
	if info.Size() != int64(expectedWalSize) {
		err = w.dataWALFile.Truncate(0)
		if err != nil {
			panic(fmt.Errorf("failed reset data wal file: %w", err))
		}
		err = w.dataWALFile.Truncate(int64(expectedWalSize))
		if err != nil {
			panic(fmt.Errorf("failed set total segments size for data wal file: %w", err))
		}
		err = w.dataWALFile.Sync()
		if err != nil {
			panic(fmt.Errorf("failed to sync data wal file: %w", err))
		}
		return 0, 0
	}
	var (
		seqBuffer [8]byte
		minSeq    uint64 = 0
		maxSeq    uint64 = 0
	)

	for segmentNum := 0; segmentNum < int(w.walSegmentsNum); segmentNum++ {
		// each offset to get header 8 byte offset [offset][len][payload] following sequence num
		offset := segmentNum * int(w.walSegmentSize)
		if _, err := w.dataWALFile.ReadAt(seqBuffer[:], int64(offset)); err != nil {
			panic(fmt.Errorf("failed full scan read recover seq wal file: %w", err))
		}
		seq := binary.LittleEndian.Uint64(seqBuffer[:])

		// if seq is less or equal zero continue , seq is always started from 1
		if seq == 0 {
			continue
		}

		// if seq is valid & minSeq still zero , assign max & min to default value of valid seq
		if minSeq == 0 {
			minSeq = seq
			maxSeq = seq
			continue
		}

		if seq < minSeq {
			minSeq = seq
		} else if seq > maxSeq {
			maxSeq = seq
		}
	}
	return minSeq, maxSeq
}

// recover reader file seq return max sequence already read , if 0 means not found, always start from 1
func (w *worker[Input]) recoverReaderSeq() uint64 {
	info, err := w.readSeqFile.Stat()
	if err != nil {
		panic(fmt.Errorf("failed get reader sequence file stats: %w", err))
	}
	expectedSeqFSize := int64(w.seqSegmentsNum) * int64(w.seqSegmentSize)
	if info.Size() != int64(expectedSeqFSize) {
		err = w.readSeqFile.Truncate(0)
		if err != nil {
			panic(fmt.Errorf("failed reset data seq file: %w", err))
		}
		err = w.readSeqFile.Truncate(int64(expectedSeqFSize))
		if err != nil {
			panic(fmt.Errorf("failed set total segments size for data seq file: %w", err))
		}
		err = w.readSeqFile.Sync()
		if err != nil {
			panic(fmt.Errorf("failed to sync data seq file: %w", err))
		}
		return 0
	}

	var (
		seqBuffer [8]byte
		maxSeq    uint64 = 0
	)

	for segmentNum := 0; segmentNum < int(w.seqSegmentsNum); segmentNum++ {
		// each offset to get header 8 byte offset [offset] following sequence num
		offset := segmentNum * int(w.seqSegmentSize)
		if _, err := w.readSeqFile.ReadAt(seqBuffer[:], int64(offset)); err != nil {
			panic(fmt.Errorf("failed full scan read recover seq from se reader file: %w", err))
		}
		seq := binary.LittleEndian.Uint64(seqBuffer[:])

		if seq > maxSeq {
			maxSeq = seq
		}
	}
	return maxSeq
}
