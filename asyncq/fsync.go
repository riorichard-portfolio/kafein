package asyncq

import "log"

func (w *worker[Input]) syncSeqFile() {
	for range w.rFsyncSig {
		err := w.readSeqFile.Sync()
		if err != nil {
			log.Printf("reader sequence file error sync:%v", err)
		}
	}
}

func (w *worker[Input]) syncWalFile() {
	for range w.wFsyncSig {
		err := w.dataWALFile.Sync()
		if err != nil {
			log.Printf("data wal file error sync:%v", err)
		}
	}
}
