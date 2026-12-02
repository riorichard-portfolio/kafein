package asyncq

import (
	"os"
	"sync/atomic"

	"github.com/riorichard-portfolio/kafein/internal/qworker"
)

type worker[Input any] struct {
	worker           *qworker.Worker[walTask[Input]]
	dataSegment      *os.File // writer data segment hot path
	offsetSegment    *os.File // reader offset segment background
	writeOffset      atomic.Uint64
	readOffset       atomic.Uint64
	readerSig        chan struct{}
}

func (w *worker[Input]) Stop() {
	w.worker.Stop()
}

func (w *worker[Input]) Run(
	flusher func(tasks []Input) error,
) {
	
}
