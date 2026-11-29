package asyncq

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func mkDirAll(durablePath string) error {
	if durablePath == "" {
		return InvalidDurablePathErr
	}
	for _, sub := range []dirType{wal, corrupted, temp} {
		if err := os.MkdirAll(filepath.Join(durablePath, string(sub)), 0755); err != nil {
			return fmt.Errorf("failed to make WAL folder: %w", err)
		}
	}
	return nil
}

func joinPath(durablePath string, dir dirType) string {
	return filepath.Join(durablePath, string(dir))
}

type WALPath struct {
	path string
}

func (w *WALPath) Path() string {
	return w.path
}

func (w *worker[Input]) recoverFileSeq() (uint64, error) {
	// access active wal path to find first sequential of further file wal
	entries, err := os.ReadDir(w.walPath)
	if err != nil {
		return 0, fmt.Errorf("failed to read wal path dir: %w", err)
	}

	// scan each file from the last to recover first entry
	for i := len(entries) - 1; i >= 0; i-- {
		// if file is folder then skip
		if entries[i].IsDir() {
			continue
		}

		// if file is not correct formatted file skip
		if !strings.HasSuffix(entries[i].Name(), string(gobF)) {
			continue
		}

		// if file is not valid hex decimal skip
		stem := strings.TrimSuffix(entries[i].Name(), string(gobF))
		if len(stem) != 16 {
			continue
		}

		// check sequential
		seq, err := strconv.ParseUint(stem, 16, 64)
		if err == nil {
			return seq, nil
		}
	}

	// empty folder -> start over from 0
	return 0, nil
}
