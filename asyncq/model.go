package asyncq

type Producer[Input any] interface {
	AddTaskQ(in Input) (err error)
}

type Worker[Input any] interface {
	Run(flusher func(tasks []Input))
}
