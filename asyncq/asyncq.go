package asyncq

import (
	"fmt"
	"sync"

	"github.com/riorichard-portfolio/kafein/internal/qworker"
)

var (
	durablePathExists sync.Map
)

// durablePath for durability task folder path
func New[Input any](
	durablePath string,
	config Config,
) (*worker[Input], *producer[Input], error) {
	if _, loaded := durablePathExists.LoadOrStore(durablePath, struct{}{}); loaded {
		return nil, nil, DurablePathExistsErr
	}
	err := mkDirAll(durablePath)
	if err != nil {
		return nil, nil, err
	}
	config.check()
	taskQueue := make(chan flushdTask[Input], config.QueueSize)
	kafeinWorker := qworker.New(
		taskQueue,
		config.WorkerBatchSize,
		config.WorkerLingerTime,
		config.FTimeout,
		func(err error) {
			fmt.Printf("FATAL: ERROR ON WAL WRITER: %v", err)
		},
	)
	worker := &worker[Input]{
		worker:           kafeinWorker,
		walPath:          joinPath(durablePath, wal),
		corruptedPath:    joinPath(durablePath, corrupted),
		tempPath:         joinPath(durablePath, temp),
		readerSig:        make(chan struct{}, 1),
		readerErrHandler: config.ErrHandler,
	}
	seq, err := worker.recoverFileSeq()
	if err != nil {
		return nil, nil, err
	}
	worker.fileSeq = seq
	producer := &producer[Input]{
		taskQueue: taskQueue,
	}
	producer.isStopped.Store(false)
	return worker, producer, nil
}
