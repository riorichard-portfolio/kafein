package asyncq

type dirType string

const (
	wal            dirType = "wal"
	corrupted      dirType = "corrupted"
	temp           dirType = "temp"
)

type fileType string

const (
	gobF       fileType = ".gob"
)
