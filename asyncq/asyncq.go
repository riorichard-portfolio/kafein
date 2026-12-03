package asyncq

import (
	"fmt"
	"os"
	"path/filepath"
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
	err := os.MkdirAll(string(asyncq), 0700)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open new folder: %w", err)
	}
	walPath := filepath.Join(string(asyncq), fmt.Sprintf("%s%s", segmentName, dotwal))
	seqPath := filepath.Join(string(asyncq), fmt.Sprintf("%s%s", segmentName, dotseq))
	walFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open data wal file: %w", err)
	}
	seqFile, err := os.OpenFile(seqPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open seq wal file: %w", err)
	}
	worker := &worker[Input]{
		worker:      kafeinWorker,
		readerSig:   make(chan struct{}, 1),
		dataWALFile: walFile,
		readSeqFile: seqFile,
	}
	producer := &producer[Input]{
		taskQueue: taskQueue,
	}
	return worker, producer, nil
}
