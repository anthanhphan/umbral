// Package vlog implements a value log for the LSM tree's value-log separation.
// Large values are stored in an append-only file, while the SSTable stores
// only a pointer (ValuePointer) to the value in the vlog.
package vlog

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/anthanhphan/umbral/internal/common/constants"
)

// ValuePointer identifies a value stored in the value log.
type ValuePointer struct {
	FileID uint64 // vlog file ID
	Offset uint64 // byte offset within file
	Size   uint32 // value size in bytes
}

// MarshalBinary serializes a ValuePointer to 20 bytes.
func (vp ValuePointer) MarshalBinary() []byte {
	buf := make([]byte, 20)
	binary.BigEndian.PutUint64(buf[0:8], vp.FileID)
	binary.BigEndian.PutUint64(buf[8:16], vp.Offset)
	binary.BigEndian.PutUint32(buf[16:20], vp.Size)
	return buf
}

// UnmarshalValuePointer deserializes a ValuePointer from 20 bytes.
func UnmarshalValuePointer(data []byte) ValuePointer {
	return ValuePointer{
		FileID: binary.BigEndian.Uint64(data[0:8]),
		Offset: binary.BigEndian.Uint64(data[8:16]),
		Size:   binary.BigEndian.Uint32(data[16:20]),
	}
}

// VLog is an append-only value log for large values.
type VLog struct {
	mu      sync.Mutex
	dir     string
	fileID  uint64
	file    *os.File
	offset  uint64
	maxSize int64 // max size before rotation

	// Memory-mapped file cache for zero-copy reads of immutable files
	mmapMu    sync.RWMutex
	mmapCache map[uint64]*mmappedFile
}

type mmappedFile struct {
	data    []byte
	lastUse int64 // unix nano for LRU (accessed atomically)
}

// NewVLog opens or creates a value log in the given directory.
func NewVLog(dir string, maxFileSize int64) (*VLog, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create vlog dir: %w", err)
	}
	if maxFileSize <= 0 {
		maxFileSize = 1 << 30 // 1 GiB default
	}

	vl := &VLog{
		dir:       dir,
		maxSize:   maxFileSize,
		mmapCache: make(map[uint64]*mmappedFile),
	}

	// Find highest existing file ID
	files, _ := filepath.Glob(filepath.Join(dir, "vlog-*.dat"))
	for _, f := range files {
		var id uint64
		base := filepath.Base(f)
		if _, err := fmt.Sscanf(base, "vlog-%d.dat", &id); err != nil {
			continue
		}
		if id >= vl.fileID {
			vl.fileID = id
		}
	}

	if err := vl.openCurrent(); err != nil {
		return nil, err
	}

	return vl, nil
}

func (vl *VLog) openCurrent() error {
	path := filepath.Join(vl.dir, fmt.Sprintf("vlog-%06d.dat", vl.fileID))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open vlog: %w", err)
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}

	vl.file = f
	vl.offset = uint64(info.Size())
	return nil
}

// Write appends a value to the vlog and returns a pointer.
// Format: [4 bytes: size][4 bytes: crc32][value bytes]
func (vl *VLog) Write(value []byte) (ValuePointer, error) {
	vl.mu.Lock()
	defer vl.mu.Unlock()

	// Rotate if needed
	if int64(vl.offset) >= vl.maxSize {
		if err := vl.rotate(); err != nil {
			return ValuePointer{}, err
		}
	}

	recordOffset := vl.offset

	// Build record: [size:4][crc:4][value]
	header := make([]byte, 8)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(value)))
	binary.BigEndian.PutUint32(header[4:8], crc32.ChecksumIEEE(value))

	if _, err := vl.file.Write(header); err != nil {
		return ValuePointer{}, fmt.Errorf("write vlog header: %w", err)
	}
	if _, err := vl.file.Write(value); err != nil {
		return ValuePointer{}, fmt.Errorf("write vlog value: %w", err)
	}

	vl.offset += uint64(8 + len(value))

	return ValuePointer{
		FileID: vl.fileID,
		Offset: recordOffset,
		Size:   uint32(len(value)),
	}, nil
}

// Read retrieves a value by its pointer.
// Uses mmap cache for immutable files and direct ReadAt for the active file.
func (vl *VLog) Read(vp ValuePointer) ([]byte, error) {
	vl.mu.Lock()
	isActive := vp.FileID == vl.fileID
	activeFile := vl.file
	vl.mu.Unlock()

	if isActive {
		return vl.readFromFile(activeFile, vp)
	}

	data, err := vl.getMmap(vp.FileID)
	if err != nil {
		return nil, err
	}

	if vp.Offset+8 > uint64(len(data)) {
		return nil, fmt.Errorf("read header: out of bounds")
	}

	size := binary.BigEndian.Uint32(data[vp.Offset : vp.Offset+4])
	expectedCRC := binary.BigEndian.Uint32(data[vp.Offset+4 : vp.Offset+8])

	if vp.Offset+8+uint64(size) > uint64(len(data)) {
		return nil, fmt.Errorf("read value: out of bounds")
	}

	value := make([]byte, size)
	copy(value, data[vp.Offset+8:vp.Offset+8+uint64(size)])

	if crc32.ChecksumIEEE(value) != expectedCRC {
		return nil, fmt.Errorf("vlog CRC mismatch at file=%d offset=%d", vp.FileID, vp.Offset)
	}

	return value, nil
}

func (vl *VLog) readFromFile(f *os.File, vp ValuePointer) ([]byte, error) {
	header := make([]byte, 8)
	if _, err := f.ReadAt(header, int64(vp.Offset)); err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}

	size := binary.BigEndian.Uint32(header[0:4])
	expectedCRC := binary.BigEndian.Uint32(header[4:8])

	value := make([]byte, size)
	if _, err := f.ReadAt(value, int64(vp.Offset)+8); err != nil {
		return nil, fmt.Errorf("read value: %w", err)
	}

	if crc32.ChecksumIEEE(value) != expectedCRC {
		return nil, fmt.Errorf("vlog CRC mismatch at file=%d offset=%d", vp.FileID, vp.Offset)
	}

	return value, nil
}

// getMmap returns a cached mmap segment, creating one if needed.
func (vl *VLog) getMmap(fileID uint64) ([]byte, error) {
	vl.mmapMu.RLock()
	if mf, ok := vl.mmapCache[fileID]; ok {
		atomic.StoreInt64(&mf.lastUse, time.Now().UnixNano())
		vl.mmapMu.RUnlock()
		return mf.data, nil
	}
	vl.mmapMu.RUnlock()

	vl.mmapMu.Lock()
	defer vl.mmapMu.Unlock()

	if mf, ok := vl.mmapCache[fileID]; ok {
		atomic.StoreInt64(&mf.lastUse, time.Now().UnixNano())
		return mf.data, nil
	}

	// Open file to mmap
	path := filepath.Join(vl.dir, fmt.Sprintf("vlog-%06d.dat", fileID))
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open vlog %d: %w", fileID, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}

	// Evict LRU if at capacity
	if len(vl.mmapCache) >= constants.MaxCachedMmaps {
		var oldestID uint64
		var oldestTime int64 = math.MaxInt64
		for id, mf := range vl.mmapCache {
			u := atomic.LoadInt64(&mf.lastUse)
			if u < oldestTime {
				oldestID = id
				oldestTime = u
			}
		}
		if old, ok := vl.mmapCache[oldestID]; ok {
			_ = syscall.Munmap(old.data)
			delete(vl.mmapCache, oldestID)
		}
	}

	data, err := syscall.Mmap(int(f.Fd()), 0, int(info.Size()), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("mmap %d: %w", fileID, err)
	}

	vl.mmapCache[fileID] = &mmappedFile{
		data:    data,
		lastUse: time.Now().UnixNano(),
	}
	return data, nil
}

func (vl *VLog) rotate() error {
	if vl.file != nil {
		_ = vl.file.Sync()
		_ = vl.file.Close()
	}
	vl.fileID++
	vl.offset = 0
	return vl.openCurrent()
}

// Sync flushes the vlog to disk.
func (vl *VLog) Sync() error {
	vl.mu.Lock()
	defer vl.mu.Unlock()
	if vl.file != nil {
		return vl.file.Sync()
	}
	return nil
}

// RemoveFile removes an obsolete vlog file and its cached mmap.
// Called during VLog GC when no live SSTable entries reference this file.
// Returns nil if the file doesn't exist (already removed).
func (vl *VLog) RemoveFile(fileID uint64) error {
	// Don't allow removing the active file
	vl.mu.Lock()
	if fileID == vl.fileID {
		vl.mu.Unlock()
		return fmt.Errorf("cannot remove active vlog file %d", fileID)
	}
	vl.mu.Unlock()

	// Unmap if mapped
	vl.mmapMu.Lock()
	if mf, ok := vl.mmapCache[fileID]; ok {
		_ = syscall.Munmap(mf.data)
		delete(vl.mmapCache, fileID)
	}
	vl.mmapMu.Unlock()

	path := filepath.Join(vl.dir, fmt.Sprintf("vlog-%06d.dat", fileID))
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove vlog %d: %w", fileID, err)
	}
	return nil
}

// Close closes the vlog file and unmaps any mapped memory.
func (vl *VLog) Close() error {
	vl.mu.Lock()
	defer vl.mu.Unlock()

	vl.mmapMu.Lock()
	for _, mf := range vl.mmapCache {
		_ = syscall.Munmap(mf.data)
	}
	vl.mmapCache = nil
	vl.mmapMu.Unlock()

	if vl.file != nil {
		_ = vl.file.Sync()
		return vl.file.Close()
	}
	return nil
}
