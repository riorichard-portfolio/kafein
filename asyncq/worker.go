package asyncq

import (
	"bytes"
	"os"
	"sync/atomic"

	"github.com/riorichard-portfolio/kafein/internal/qworker"
)

type worker[Input any] struct {
	worker *qworker.Worker[walTask[Input]]

	// wal file config
	dataWALFile *os.File // writer data wal hot path
	readSeqFile *os.File // reader sequence background

	// segment grid in file set first
	walSegmentsNum uint64 // total amount of segments , each segment is 64kb contains [16b meta,payload]
	walSegmentSize uint64 // each wal segment size , 64 kb for now
	seqSegmentsNum uint8  // total amount of segments for sequence file , now probably 10
	seqSegmentSize uint8  // each seq segment size , 8byte only for uint

	// sequences
	nextWSeq atomic.Uint64 // segment written sequential
	nextRSeq atomic.Uint64 // segment read sequential

	// reusable buffers (initiate first)
	wSegment []byte // reused buffer wal segment to write wal
	rSegment []byte // reused buffer seq reader segment to read wal

	// signals
	readerSig chan struct{}
	wFsyncSig chan struct{}
	rFsyncSig chan struct{}

	// reader decoder
	decodedWal []Input
	reader     *bytes.Reader
}

func (w *worker[Input]) Stop() {
	w.worker.Stop()
}

func (w *worker[Input]) initCfg() {
	// basic config for wal & segments
	w.walSegmentsNum = 2 * 1024
	w.walSegmentSize = 64 * 1024
	w.seqSegmentsNum = 10
	w.seqSegmentSize = 8
	// basic reusable byte buffer & reader
	w.wSegment = make([]byte, w.walSegmentSize)
	w.rSegment = make([]byte, w.walSegmentSize)
	w.reader = bytes.NewReader(nil)
	// signals
	w.readerSig = make(chan struct{}, 1)
	w.wFsyncSig = make(chan struct{}, 1)
	w.rFsyncSig = make(chan struct{}, 1)
}

func (w *worker[Input]) Run(
	flusher func(tasks []Input) error,
) {
	w.initCfg()
	// sequences saved from wal file
	minSeq, maxSeq := w.recoverWalSeq()
	// next writer sequence found is max sequence + 1
	nextWSeq := maxSeq + 1
	// next reader sequence found is max sequence + 1
	nextRSeq := w.recoverReaderSeq() + 1
	if nextRSeq < nextWSeq {
		w.nextWSeq.Store(nextWSeq)
		w.nextRSeq.Store(max(minSeq, nextRSeq))
	} else {
		w.nextRSeq.Store(nextRSeq)
		w.nextWSeq.Store(nextRSeq)
	}
	go w.syncSeqFile()
	go w.syncWalFile()
	go w.readWal(flusher)
	w.triggerReader()
	w.worker.RunWorker(w.writeWal)
}

func (w *worker[Input]) triggerReader() {
	select {
	case w.readerSig <- struct{}{}:
	default:
	}
}

func (w *worker[Input]) triggerWFSync() {
	select {
	case w.wFsyncSig <- struct{}{}:
	default:
	}
}

func (w *worker[Input]) triggerRFSync() {
	select {
	case w.rFsyncSig <- struct{}{}:
	default:
	}
}
