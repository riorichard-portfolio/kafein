package asyncq

import (
	"encoding/json"
	"fmt"
	"sync/atomic"
)

type producer[Input any] struct {
	taskQueue chan walTask[Input]
	isStopped atomic.Bool
}

func (p *producer[Input]) Stop() {
	p.isStopped.Store(true)
}

func (p *producer[Input]) AddTaskQ(in Input) (err error) {
	if p.isStopped.Load() {
		return ProducerStoppedErr
	}
	jsonIn, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("error json marshalling: %w", err)
	}
	errChan := make(chan error, 1)
	select {
	case p.taskQueue <- walTask[Input]{
		jsonIn:   jsonIn,
		replyErr: errChan,
	}:
		err := <-errChan
		return err
	default:
		return QueueFullErr
	}
}
