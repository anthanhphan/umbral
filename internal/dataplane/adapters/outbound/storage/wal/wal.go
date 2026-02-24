// Package wal implements a Write-Ahead Log for durability.
// It provides append-only segment files with group commit (batch fsync).
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/anthanhphan/umbral/internal/common/constants"
)

// Entry represents a single WAL entry.
type Entry struct {
	Key       string
	Value     []byte
	Version   uint64 // HLC physical_ms for ordering
	Logical   int32
	Flags     uint32
	ValueHash []byte // xxhash64 digest of Value
	ValueCRC  uint32 // CRC32 of Value
	WriterID  string // writer node ID for HLC tiebreaking
}

// WAL is a write-ahead log backed by append-only segment files.
type WAL struct {
	mu      sync.Mutex
	dir     string
	file    *os.File
	buf     *bufio.Writer // buffered writer over file
	size    int64
	maxSize int64
	seqNum  uint64
}

// NewWAL opens or creates a WAL in the given directory.
func NewWAL(dir string, maxSegmentSize int64) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create WAL dir: %w", err)
	}

	if maxSegmentSize <= 0 {
		maxSegmentSize = 64 * 1024 * 1024 // 64 MiB default
	}

	w := &WAL{
		dir:     dir,
		maxSize: maxSegmentSize,
	}

	if err := w.openCurrentSegment(); err != nil {
		return nil, err
	}

	return w, nil
}

func (w *WAL) openCurrentSegment() error {
	path := filepath.Join(w.dir, fmt.Sprintf("wal-%06d.log", w.seqNum))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open segment: %w", err)
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("stat segment: %w", err)
	}

	w.file = f
	w.buf = bufio.NewWriterSize(f, constants.WALBufSize)
	w.size = info.Size()
	return nil
}

// Append writes an entry to the WAL and fsyncs for durability.
func (w *WAL) Append(e Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.appendLocked(e); err != nil {
		return err
	}
	if err := w.buf.Flush(); err != nil {
		return err
	}
	return w.file.Sync()
}

// AppendBatch writes multiple entries and fsyncs once (group commit).
func (w *WAL) AppendBatch(entries []Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, e := range entries {
		if err := w.appendLocked(e); err != nil {
			return err
		}
	}

	if err := w.buf.Flush(); err != nil {
		return err
	}
	return w.file.Sync()
}

func (w *WAL) appendLocked(e Entry) error {
	if w.size >= w.maxSize {
		if err := w.rotate(); err != nil {
			return err
		}
	}

	data := encodeEntry(e)
	n, err := w.buf.Write(data)
	if err != nil {
		return fmt.Errorf("write entry: %w", err)
	}
	w.size += int64(n)
	return nil
}

func (w *WAL) rotate() error {
	if w.file != nil {
		_ = w.buf.Flush()
		_ = w.file.Sync()
		_ = w.file.Close()
	}
	w.seqNum++
	return w.openCurrentSegment()
}

// Sync forces a flush to disk.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	if err := w.buf.Flush(); err != nil {
		return err
	}
	return w.file.Sync()
}

// SegmentNum returns the current WAL segment sequence number.
// Used by the engine to track which segments have been flushed to SSTable.
func (w *WAL) SegmentNum() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.seqNum
}

// TruncateBefore deletes all WAL segment files with sequence numbers
// strictly less than seqNum. Called after a successful memtable flush
// to prevent unbounded WAL growth.
func (w *WAL) TruncateBefore(seqNum uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	files, err := filepath.Glob(filepath.Join(w.dir, "wal-*.log"))
	if err != nil {
		return fmt.Errorf("glob WAL files: %w", err)
	}

	for _, path := range files {
		var fileSeq uint64
		base := filepath.Base(path)
		if _, err := fmt.Sscanf(base, "wal-%d.log", &fileSeq); err != nil {
			continue
		}
		if fileSeq < seqNum {
			_ = os.Remove(path)
		}
	}
	return nil
}

// Close closes the WAL.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file != nil {
		_ = w.buf.Flush()
		_ = w.file.Sync()
		return w.file.Close()
	}
	return nil
}

// Recover reads all WAL segment files and returns the entries.
func Recover(dir string) ([]Entry, error) {
	files, err := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	if err != nil {
		return nil, fmt.Errorf("glob WAL files: %w", err)
	}

	var entries []Entry
	for _, path := range files {
		fileEntries, err := readSegment(path)
		if err != nil {
			return nil, fmt.Errorf("read segment %s: %w", path, err)
		}
		entries = append(entries, fileEntries...)
	}
	return entries, nil
}

func readSegment(path string) ([]Entry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	var entries []Entry
	for {
		e, err := decodeEntry(f)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			// Corrupted entry — stop reading this segment
			break
		}
		entries = append(entries, e)
	}
	return entries, nil
}

// Entry format on disk (v2):
// [4 bytes: total_len] [4 bytes: crc32]
// [8 bytes: version] [4 bytes: logical] [4 bytes: flags]
// [4 bytes: value_crc] [4 bytes: value_hash_len] [value_hash bytes]
// [4 bytes: writer_id_len] [writer_id bytes]
// [4 bytes: key_len] [key bytes] [value bytes]

func encodeEntry(e Entry) []byte {
	keyLen := len(e.Key)
	valLen := len(e.Value)
	hashLen := len(e.ValueHash)
	writerLen := len(e.WriterID)

	// version(8) + logical(4) + flags(4) + value_crc(4) +
	// hash_len(4) + hash + writer_len(4) + writer + key_len(4) + key + value
	totalPayload := 8 + 4 + 4 + 4 + 4 + hashLen + 4 + writerLen + 4 + keyLen + valLen
	totalLen := 4 + 4 + totalPayload // total_len + crc + payload

	buf := make([]byte, totalLen)
	binary.BigEndian.PutUint32(buf[0:4], uint32(totalPayload))

	// Payload starts at offset 8
	offset := 8
	binary.BigEndian.PutUint64(buf[offset:offset+8], e.Version)
	offset += 8
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(e.Logical))
	offset += 4
	binary.BigEndian.PutUint32(buf[offset:offset+4], e.Flags)
	offset += 4
	binary.BigEndian.PutUint32(buf[offset:offset+4], e.ValueCRC)
	offset += 4
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(hashLen))
	offset += 4
	copy(buf[offset:offset+hashLen], e.ValueHash)
	offset += hashLen
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(writerLen))
	offset += 4
	copy(buf[offset:offset+writerLen], e.WriterID)
	offset += writerLen
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(keyLen))
	offset += 4
	copy(buf[offset:offset+keyLen], e.Key)
	offset += keyLen
	copy(buf[offset:offset+valLen], e.Value)

	// CRC over payload
	crc := crc32.ChecksumIEEE(buf[8:])
	binary.BigEndian.PutUint32(buf[4:8], crc)

	return buf
}

func decodeEntry(r io.Reader) (Entry, error) {
	header := make([]byte, 8)
	if _, err := io.ReadFull(r, header); err != nil {
		return Entry{}, err
	}

	totalPayload := binary.BigEndian.Uint32(header[0:4])
	expectedCRC := binary.BigEndian.Uint32(header[4:8])

	payload := make([]byte, totalPayload)
	if _, err := io.ReadFull(r, payload); err != nil {
		return Entry{}, err
	}

	actualCRC := crc32.ChecksumIEEE(payload)
	if actualCRC != expectedCRC {
		return Entry{}, fmt.Errorf("CRC mismatch: expected %d, got %d", expectedCRC, actualCRC)
	}

	offset := 0
	version := binary.BigEndian.Uint64(payload[offset : offset+8])
	offset += 8
	logical := int32(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	flags := binary.BigEndian.Uint32(payload[offset : offset+4])
	offset += 4
	valueCRC := binary.BigEndian.Uint32(payload[offset : offset+4])
	offset += 4
	hashLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	var valueHash []byte
	if hashLen > 0 {
		valueHash = make([]byte, hashLen)
		copy(valueHash, payload[offset:offset+hashLen])
	}
	offset += hashLen
	writerLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	writerID := string(payload[offset : offset+writerLen])
	offset += writerLen
	keyLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	key := string(payload[offset : offset+keyLen])
	offset += keyLen
	value := payload[offset:]

	return Entry{
		Key:       key,
		Value:     value,
		Version:   version,
		Logical:   logical,
		Flags:     flags,
		ValueHash: valueHash,
		ValueCRC:  valueCRC,
		WriterID:  writerID,
	}, nil
}
