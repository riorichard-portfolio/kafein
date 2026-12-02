package asyncq

import (
	"fmt"
	"sync"
	"time"

	"github.com/riorichard-portfolio/kafein/internal/qworker"
)

var (
	segmentNameExists sync.Map
)

// segmentName for durability task folder path
func New[Input any](
	segmentName string,
	config Config,
) (*worker[Input], *producer[Input], error) {
	if segmentName == "" {
		return nil, nil, InvalidSegmentNameErr
	}
	if _, loaded := segmentNameExists.LoadOrStore(segmentName, struct{}{}); loaded {
		return nil, nil, SegmentNameExistsErr
	}
	config.check()
	taskQueue := make(chan walTask[Input], config.QueueSize)
	kafeinWorker := qworker.New(
		taskQueue,
		config.WorkerBatchSize,
		config.WorkerLingerTime,
		10*time.Millisecond,
		func(err error) {
			fmt.Printf("FATAL: ERROR ON WAL WRITER: %v", err)
		},
	)
	worker := &worker[Input]{
		worker:    kafeinWorker,
		readerSig: make(chan struct{}, 1),
	}
	producer := &producer[Input]{
		taskQueue: taskQueue,
	}
	return worker, producer, nil
}
