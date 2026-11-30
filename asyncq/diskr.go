package asyncq

import (
	"bufio"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

const maxWALPayloadSize = 64 * 1024 * 1024 // 64 MB sanity cap against header bit-flip

func (w *worker[Input]) handleEachWal(
	fileName string,
	flusherWAL func(tasks []Task[Input]) error,
) (string, error) {
	// open file name from wal path
	filePath := filepath.Join(w.walPath, fileName)
	// open read-only wal file path
	file, err := os.Open(filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return filePath, fmt.Errorf("wal file not exists")
		}
		return filePath, fmt.Errorf("failed open file path: %w", err)
	}
	isFileOpen := true
	defer func() {
		if isFileOpen {
			file.Close()
		}
	}()

	// 1. read & validate 8-byte header [[len(payload)][CRC32]]
	var header [8]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return w.quarantineCorruptWAL(file, &isFileOpen, filePath, fileName,
				fmt.Errorf("corrupt or truncated header: %w", err))
		}
		return filePath, fmt.Errorf("failed reading wal header: %w", err)
	}

	expectedLen := binary.LittleEndian.Uint32(header[0:4])
	expectedCRC := binary.LittleEndian.Uint32(header[4:8])

	if expectedLen == 0 || expectedLen > maxWALPayloadSize {
		return w.quarantineCorruptWAL(file, &isFileOpen, filePath, fileName,
			fmt.Errorf("invalid payload length %d", expectedLen))
	}

	// 2. stream decode in 16 KB chunks while computing CRC32C
	bufReader := bufio.NewReaderSize(file, 16*1024)
	limited := &io.LimitedReader{
		R: bufReader,
		N: int64(expectedLen),
	}
	hasher := crc32.New(crcTable)
	tee := io.TeeReader(limited, hasher)

	var payload []Input
	decoder := gob.NewDecoder(tee)
	if err := decoder.Decode(&payload); err != nil {
		return w.quarantineCorruptWAL(file, &isFileOpen, filePath, fileName,
			fmt.Errorf("failed gob decode: %w", err))
	}

	// 3. verify exact payload boundaries (anti-truncated & anti-trailing bytes)
	if _, err := io.Copy(io.Discard, tee); err != nil {
		return w.quarantineCorruptWAL(file, &isFileOpen, filePath, fileName,
			fmt.Errorf("failed draining remaining payload stream: %w", err))
	}
	if limited.N != 0 {
		return w.quarantineCorruptWAL(file, &isFileOpen, filePath, fileName,
			fmt.Errorf("truncated payload: missing %d bytes", limited.N))
	}
	if _, err := bufReader.ReadByte(); err != io.EOF {
		return w.quarantineCorruptWAL(file, &isFileOpen, filePath, fileName,
			fmt.Errorf("trailing garbage bytes detected"))
	}

	// 4. verify CRC32C checksum before passing data to consumer
	if actualCRC := hasher.Sum32(); actualCRC != expectedCRC {
		return w.quarantineCorruptWAL(file, &isFileOpen, filePath, fileName,
			fmt.Errorf("crc32 mismatch: expected %08x, got %08x", expectedCRC, actualCRC))
	}

	// close file descriptor before slow consumer flush & file removal (mandatory on Windows)
	if err := file.Close(); err != nil {
		return filePath, fmt.Errorf("failed closing wal file before flush: %w", err)
	}
	isFileOpen = false

	// 5. map decoded inputs to Task slice and flush to downstream consumer
	tasks := make([]Task[Input], len(payload))
	for i := range payload {
		tasks[i] = Task[Input]{
			input: payload[i], // sesuaikan nama field jika di struct Task[Input] berbeda
		}
	}

	if err := flusherWAL(tasks); err != nil {
		// keep WAL file intact on downstream/DB failure so next cycle retries it
		return filePath, fmt.Errorf("failed flushing wal batch to consumer: %w", err)
	}

	// 6. delete processed WAL file and sync directory metadata
	if err := os.Remove(filePath); err != nil {
		return filePath, fmt.Errorf("failed removing processed wal file: %w", err)
	}
	if runtime.GOOS != "windows" {
		if err := syncWALDir(w.walPath); err != nil {
			return filePath, fmt.Errorf("failed syncing wal directory after delete: %w", err)
		}
	}

	return filePath, nil
}

func (w *worker[Input]) quarantineCorruptWAL(
	file *os.File,
	isFileOpen *bool,
	filePath string,
	fileName string,
	corruptErr error,
) (string, error) {
	// close file before moving file to corrupted directory
	if *isFileOpen {
		if err := file.Close(); err != nil {
			return filePath, fmt.Errorf("failed closing corrupt wal file: %w", err)
		}
		*isFileOpen = false
	}

	corruptPath := filepath.Join(w.corruptedPath, fileName)
	if err := os.Rename(filePath, corruptPath); err != nil {
		return filePath, fmt.Errorf("failed moving corrupt wal to %s: %w", corruptPath, err)
	}

	if runtime.GOOS != "windows" {
		if err := syncWALDir(w.corruptedPath); err != nil {
			return corruptPath, fmt.Errorf("failed syncing corrupted directory: %w", err)
		}
		if err := syncWALDir(w.walPath); err != nil {
			return corruptPath, fmt.Errorf("failed syncing wal directory after quarantine: %w", err)
		}
	}

	return corruptPath, corruptErr
}

// write metadata dirpath for after quarantine or removing file
func syncWALDir(dirPath string) error {
	dir, err := os.Open(dirPath)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (w *worker[Input]) readWAL(
	flusherWAL func(tasks []Task[Input]) error,
) {
	// scan whole directory of active wal path
	entries, err := os.ReadDir(w.walPath)
	if err != nil {
		w.readerErrHandler(WALPath{
			path: w.walPath,
		}, fmt.Errorf("error reading wal directory: %w", err))
		return
	}

	// wal indices to be rescaned further
	walIdx := make([]int, 0, len(entries))

	// scan only to filer valid gobs file , poison & error tombstone file
	for i := range entries {
		switch {
		case entries[i].IsDir():
			continue
		case strings.HasSuffix(entries[i].Name(), string(gobF)):
			walIdx = append(walIdx, i)
		}
	}

	// scanning valid wal indices
	for _, i := range walIdx {
		fileName := entries[i].Name()
		filePath, err := w.handleEachWal(fileName,flusherWAL)
		if err != nil {
			w.readerErrHandler(WALPath{
				path: filePath,
			}, err)
			continue
		}
	}

}

func (w *worker[Input]) readWALOnSIG(
	flusherWAL func(tasks []Task[Input]) error,
) {
	for range w.readerSig {
		w.readWAL(flusherWAL)
	}
}
