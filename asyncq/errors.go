package asyncq

import "errors"

var (
	QueueFullErr          = errors.New("queue full cannot add more task")
	ProducerStoppedErr    = errors.New("producer is stopped")
	InvalidSegmentNameErr = errors.New("segment name must be a valid name")
	SegmentNameExistsErr  = errors.New("segment name already exists")
	DiskFullErr           = errors.New("disk storage full")
	TooLargePayloadErr    = errors.New("payload is too large")
)
