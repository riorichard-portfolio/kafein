package asyncq

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type byteCounter uint32

func (c *byteCounter) Write(p []byte) (int, error) {
	*c += byteCounter(len(p))
	return len(p), nil
}

func (w *worker[Input]) flushFailed(tasks []flushdTask[Input]) {
	for _, t := range tasks {
		t.replyErr <- FailedDiskWriteErr
	}
}

func (w *worker[Input]) flushSuccess(tasks []flushdTask[Input]) {
	for _, t := range tasks {
		t.replyErr <- nil
	}
}

func (w *worker[Input]) flushStopped(tasks []flushdTask[Input]) {
	for _, t := range tasks {
		t.replyErr <- DiskStopWriteErr
	}
}

func (w *worker[Input]) flushToDisk(ctx context.Context, tasks []flushdTask[Input]) error {
	if w.isFsyncStopped.Load() {
		w.flushStopped(tasks)
		return DiskStopWriteErr
	}

	// wal temp file path targeting uniqueness in wal temp path
	// wal temp can overwrite stuck temp file with same file name
	unixMicro := time.Now().UnixMicro()
	tempDirPath := filepath.Join(w.tempPath, fmt.Sprintf("%d", unixMicro))

	// open first in temp directory
	file, err := os.OpenFile(tempDirPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		w.flushFailed(tasks)
		return fmt.Errorf("failed to write wal on temporary dir:%w", err)
	}
	isFileOpen := true
	isFileOnTemp := true
	defer func() {
		if isFileOpen {
			file.Close()
		}
		if isFileOnTemp {
			os.Remove(tempDirPath)
		}
	}()

	// payload from all inputs in single slice preparing for encoding
	payload := make([]Input, 0, len(tasks))
	for _, t := range tasks {
		payload = append(payload, t.input)
	}

	// 16 KB fixed chunk writer + local CRC32 hasher (no worker struct fields needed)
	writer := bufio.NewWriterSize(file, 16*1024)
	hasher := crc32.New(crcTable)
	var payloadLen byteCounter

	// reserve 8-byte header placeholder [[len(payload)][CRC]] at offset 0
	var header [8]byte
	if _, err := writer.Write(header[:]); err != nil {
		w.flushFailed(tasks)
		return fmt.Errorf("failed to write header: %w", err)
	}

	// stream encode with go binary in 16 KB chunks while computing CRC32 & length
	encoder := gob.NewEncoder(io.MultiWriter(writer, hasher, &payloadLen))
	if err := encoder.Encode(payload); err != nil {
		w.flushFailed(tasks)
		return fmt.Errorf("failed to encode payload in flush to disk:%w", err)
	}

	// Flush remaining chunk from buffer Go to OS Page Cache
	if err := writer.Flush(); err != nil {
		w.flushFailed(tasks)
		return fmt.Errorf("failed to flush bytes to os page cache:%w", err)
	}

	// patch real 8-byte header [[len(payload)][CRC]] at offset 0 before fsync
	binary.LittleEndian.PutUint32(header[0:4], uint32(payloadLen))
	binary.LittleEndian.PutUint32(header[4:8], hasher.Sum32())
	if _, err := file.WriteAt(header[:], 0); err != nil {
		w.flushFailed(tasks)
		return fmt.Errorf("failed to patch header at offset 0: %w", err)
	}

	// Sync from OS to Disk physically (100% Durable in temp)
	if err := file.Sync(); err != nil {
		w.flushFailed(tasks)
		w.isFsyncStopped.Store(true)
		return fmt.Errorf("failed to sync file to make sure file is durable in disk:%w", err)
	}

	// close file before rename (mandatory, especially on windows)
	if err := file.Close(); err != nil {
		w.flushFailed(tasks)
		return fmt.Errorf("failed to close temp file before removing to wal directory:%w", err)
	}
	isFileOpen = false

	// atomicly remove from temp to wal path (1x syscall rename)
	fileSeq := w.getFileSequence()
	walDirPath := filepath.Join(w.walPath, fmt.Sprintf("%016x%s", fileSeq, gobF))
	if err := os.Rename(tempDirPath, walDirPath); err != nil {
		w.flushFailed(tasks)
		return fmt.Errorf("failed to rename file path to wal directory:%w", err)
	}
	isFileOnTemp = false

	// if windows skip directory sync
	if runtime.GOOS != "windows" {
		// 6. Sync the walPath for durability
		dir, err := os.Open(w.walPath)
		if err != nil {
			w.isFsyncStopped.Store(true)
			w.flushFailed(tasks)
			return fmt.Errorf("failed to open new wal path:%w", err)
		}
		defer dir.Close()

		if err := dir.Sync(); err != nil {
			w.isFsyncStopped.Store(true)
			w.flushFailed(tasks)
			return fmt.Errorf("failed to move data from temp to wal for durability:%w", err)
		}
	}
	w.commitedSeq.Store(fileSeq)
	w.flushSuccess(tasks)

	// send reader signal to read WAL
	select {
	case w.readerSig <- struct{}{}:
	default:
	}

	return nil
}
