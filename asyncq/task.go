package asyncq

type walTask[Input any] struct {
	jsonIn   []byte
	replyErr chan error
}
