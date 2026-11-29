package asyncq

import (
	"sync/atomic"

	"github.com/riorichard-portfolio/kafein/internal/qworker"
)

type worker[Input any] struct {
	worker           *qworker.Worker[flushdTask[Input]]
	walPath          string
	corruptedPath    string
	tempPath         string
	readerSig        chan struct{}
	readerErrHandler func(walPath WALPath, err error)
	fileSeq          uint64
	isFsyncStopped   atomic.Bool
	commitedSeq      atomic.Uint64
}

func (w *worker[Input]) Stop() {
	w.worker.Stop()
}

func (w *worker[Input]) Run(
	flusher func(tasks []Task[Input]) error,
) {
	// run kafein worker (goroutine) to flush to disk when running
	w.worker.RunWorker(w.flushToDisk)

	// background for wal reader , first scan then accepting reader signal
	go func() {
		w.readWAL(flusher)
		w.readWALOnSIG(flusher)
	}()
}

func (w *worker[Input]) getFileSequence() uint64 {
	w.fileSeq++
	return w.fileSeq
}
