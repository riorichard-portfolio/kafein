package asyncq

type dirType string
type fileExt string

const (
	asyncq dirType = "asyncq"
	dotwal fileExt = ".wal"
	dotseq fileExt = ".seq"
)
