package raft

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Write-ahead log format
//
// The log lives in one append-only file, "wal". It is a sequence of records:
//
//	uint32 payload length | uint32 CRC-32C of payload | payload
//
// and the payload's first byte is the record type:
//
//	base       index u64, term u64                     (always the first record)
//	hard state term u64, vote length u16, vote bytes
//	entries    count u32, then per entry:
//	           index u64, term u64, type u8, data length u32, data
//
// Replaying an entry with index i truncates the log after i-1 first, so a
// follower replacing a conflicting suffix simply appends the new entries.
// Every write is synced before the next one starts, so a write that a crash has
// torn is the last thing in the file. It can be cut short, and after a power
// failure any of its sectors can read as zeros, including the one with the
// header. An unreadable record is therefore discarded on open if no intact
// record follows it, and reported as corruption otherwise.
//
// Taking a snapshot rewrites the log: the new snapshot is written atomically
// to "snapshot", then a fresh log with a base record, the hard state and the
// remaining entries is written to a temporary file and renamed over "wal".
// A crash between the two leaves a snapshot newer than the log's base, which
// the node reconciles on startup.
const (
	walFile      = "wal"
	snapshotFile = "snapshot"

	recordHeaderSize = 8
	maxRecordSize    = 1 << 30

	recBase      byte = 1
	recHardState byte = 2
	recEntries   byte = 3
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// FileStorage is a Storage backed by a write-ahead log and a snapshot file in
// a directory. Every write is fsynced before it returns; the node batches
// concurrent proposals into one Append (group commit), so a single fsync
// covers many client writes.
type FileStorage struct {
	dir string

	mu     sync.Mutex
	wal    *os.File
	size   int
	syncs  int
	closed bool
	// Index range of the stored log, used to validate appends.
	first, last uint64

	// Loaded at open, handed out once by Load.
	hs       HardState
	entries  []Entry
	snapshot []byte
}

// NewFileStorage opens (creating if needed) a storage directory and replays
// its write-ahead log. What it has read is durable when it returns: a process
// that died between a write and its fsync leaves records that are in the page
// cache only, and the node is about to act on them.
func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	fs := &FileStorage{dir: dir}
	snap, err := os.ReadFile(filepath.Join(dir, snapshotFile)) // #nosec G304 -- fixed name in the data dir
	switch {
	case err == nil:
		fs.snapshot = snap
	case !errors.Is(err, os.ErrNotExist):
		return nil, fmt.Errorf("read snapshot: %w", err)
	}

	path := filepath.Join(dir, walFile)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600) // #nosec G304 -- fixed name in the data dir
	if err != nil {
		return nil, fmt.Errorf("open wal: %w", err)
	}
	hs, entries, good, err := replayWAL(f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	// Drop a torn tail so new records follow the last good one.
	if err := f.Truncate(good); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("truncate wal: %w", err)
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("seek wal: %w", err)
	}
	fs.wal, fs.size, fs.hs, fs.entries = f, int(good), hs, entries
	if len(entries) > 0 {
		fs.first, fs.last = entries[0].Index, entries[len(entries)-1].Index
	}
	if good == 0 {
		// Fresh log: start it with an empty base so replay has a sentinel.
		if err := fs.write(encodeBase(Entry{})); err != nil {
			_ = f.Close()
			return nil, err
		}
	} else if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("fsync wal: %w", err)
	}
	// Without this a power failure could take away the name of a new log, and
	// with it everything written until the first snapshot renames another one
	// into place.
	if err := syncDir(dir); err != nil {
		_ = f.Close()
		return nil, err
	}
	return fs, nil
}

// Load implements Storage.
func (f *FileStorage) Load() (HardState, []Entry, []byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.entries) == 0 {
		return f.hs, nil, f.snapshot, nil
	}
	return f.hs, cloneEntries(f.entries), clone(f.snapshot), nil
}

// SetHardState implements Storage.
func (f *FileStorage) SetHardState(hs HardState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.write(encodeHardState(hs))
}

// Append implements Storage. All entries go out in one record and one fsync.
func (f *FileStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[i-1].Index+1 {
			return fmt.Errorf("raft: append: non-contiguous entries %d, %d", entries[i-1].Index, entries[i].Index)
		}
	}
	start, end := entries[0].Index, entries[len(entries)-1].Index
	if start > f.last+1 {
		return fmt.Errorf("raft: append: gap between stored index %d and %d", f.last, start)
	}
	if end <= f.first {
		return nil // covered by the snapshot
	}
	if err := f.write(encodeEntries(entries)); err != nil {
		return err
	}
	f.last = end
	return nil
}

// SaveSnapshot implements Storage.
func (f *FileStorage) SaveSnapshot(snapshot []byte, hs HardState, entries []Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errors.New("raft: storage closed")
	}
	if err := writeFileAtomic(f.dir, snapshotFile, snapshot); err != nil {
		return err
	}
	var buf []byte
	buf = append(buf, encodeBase(entries[0])...)
	buf = append(buf, encodeHardState(hs)...)
	if len(entries) > 1 {
		buf = append(buf, encodeEntries(entries[1:])...)
	}
	if err := writeFileAtomic(f.dir, walFile, buf); err != nil {
		return err
	}
	nf, err := os.OpenFile(filepath.Join(f.dir, walFile), os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("reopen wal: %w", err)
	}
	_ = f.wal.Close()
	f.wal, f.size = nf, len(buf)
	f.first, f.last = entries[0].Index, entries[len(entries)-1].Index
	f.syncs++
	return nil
}

// StateSize implements Storage: the size of the write-ahead log.
func (f *FileStorage) StateSize() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.size
}

// Syncs returns how many durable writes the storage has made. Comparing it
// with the number of proposals shows the effect of group commit.
func (f *FileStorage) Syncs() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.syncs
}

// Close closes the log file. Stop the node before closing its storage.
func (f *FileStorage) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	f.closed = true
	return f.wal.Close()
}

// write appends framed records and fsyncs. Caller holds mu.
func (f *FileStorage) write(rec []byte) error {
	if f.closed {
		return errors.New("raft: storage closed")
	}
	if _, err := f.wal.Write(rec); err != nil {
		return fmt.Errorf("write wal: %w", err)
	}
	if err := f.wal.Sync(); err != nil {
		return fmt.Errorf("fsync wal: %w", err)
	}
	f.size += len(rec)
	f.syncs++
	return nil
}

// --- encoding ---

func frame(payload []byte) []byte {
	rec := make([]byte, recordHeaderSize, recordHeaderSize+len(payload))
	binary.LittleEndian.PutUint32(rec[0:4], uint32(len(payload))) // #nosec G115 -- bounded by maxRecordSize
	binary.LittleEndian.PutUint32(rec[4:8], crc32.Checksum(payload, crcTable))
	return append(rec, payload...)
}

func encodeBase(sentinel Entry) []byte {
	p := make([]byte, 0, 17)
	p = append(p, recBase)
	p = binary.LittleEndian.AppendUint64(p, sentinel.Index)
	p = binary.LittleEndian.AppendUint64(p, sentinel.Term)
	return frame(p)
}

func hardStateSize(hs HardState) int { return 1 + 8 + 2 + len(hs.VotedFor) }

func encodeHardState(hs HardState) []byte {
	p := make([]byte, 0, hardStateSize(hs))
	p = append(p, recHardState)
	p = binary.LittleEndian.AppendUint64(p, hs.Term)
	p = binary.LittleEndian.AppendUint16(p, uint16(len(hs.VotedFor))) // #nosec G115 -- node IDs are short
	p = append(p, hs.VotedFor...)
	return frame(p)
}

func entrySize(e Entry) int { return 8 + 8 + 1 + 4 + len(e.Data) }

func encodeEntries(entries []Entry) []byte {
	size := 1 + 4
	for _, e := range entries {
		size += entrySize(e)
	}
	p := make([]byte, 0, size)
	p = append(p, recEntries)
	p = binary.LittleEndian.AppendUint32(p, uint32(len(entries))) // #nosec G115 -- batch sizes are small
	for _, e := range entries {
		p = binary.LittleEndian.AppendUint64(p, e.Index)
		p = binary.LittleEndian.AppendUint64(p, e.Term)
		p = append(p, byte(e.Type))
		p = binary.LittleEndian.AppendUint32(p, uint32(len(e.Data))) // #nosec G115 -- bounded by maxRecordSize
		p = append(p, e.Data...)
	}
	return frame(p)
}

// replayWAL reads every record and rebuilds the hard state and log. It
// returns the offset just past the last complete record.
func replayWAL(r io.ReadSeeker) (HardState, []Entry, int64, error) {
	var (
		hs      HardState
		log     []Entry
		offset  int64
		header  [recordHeaderSize]byte
		br      = bufio.NewReaderSize(r, 1<<16)
		corrupt = func(format string, args ...any) error {
			return fmt.Errorf("%w: wal offset %d: %s", ErrCorrupt, offset, fmt.Sprintf(format, args...))
		}
	)
	for {
		if _, err := io.ReadFull(br, header[:]); err != nil {
			// EOF: clean end. ErrUnexpectedEOF: torn header at the tail.
			return hs, log, offset, nil
		}
		n := binary.LittleEndian.Uint32(header[0:4])
		sum := binary.LittleEndian.Uint32(header[4:8])
		var damage string
		var payload []byte
		if n == 0 || n > maxRecordSize {
			damage = fmt.Sprintf("bad record length %d", n)
		} else if payload = readUpTo(br, int(n)); len(payload) < int(n) {
			damage = fmt.Sprintf("record of %d bytes cut short", n)
		} else if crc32.Checksum(payload, crcTable) != sum {
			damage = "checksum mismatch"
		}
		if damage != "" {
			torn, err := tornFrom(r, offset)
			if err != nil {
				return hs, nil, 0, err
			}
			if torn {
				return hs, log, offset, nil
			}
			return hs, nil, 0, corrupt("%s", damage)
		}
		var err error
		hs, log, err = applyRecord(hs, log, payload)
		if err != nil {
			return hs, nil, 0, corrupt("%v", err)
		}
		offset += int64(recordHeaderSize) + int64(n)
	}
}

// readUpTo reads n bytes, or fewer if the input ends before. It does not trust
// n, which can come from a damaged header, with an allocation.
func readUpTo(r io.Reader, n int) []byte {
	var b bytes.Buffer
	_, _ = io.CopyN(&b, r, int64(n)) // a read error looks like the end; tornFrom reads again and reports it
	return b.Bytes()
}

// tornFrom reports whether the unreadable record at offset is a torn write,
// which nothing can follow, rather than damage to a record that was durable:
// then the ones after it are still intact.
func tornFrom(r io.ReadSeeker, offset int64) (bool, error) {
	if _, err := r.Seek(offset, io.SeekStart); err != nil {
		return false, fmt.Errorf("seek wal: %w", err)
	}
	rest, err := io.ReadAll(r)
	if err != nil {
		return false, fmt.Errorf("read wal: %w", err)
	}
	for i := 1; len(rest)-i > recordHeaderSize; i++ {
		n := uint64(binary.LittleEndian.Uint32(rest[i:]))
		payload := rest[i+recordHeaderSize:]
		if n == 0 || n > uint64(len(payload)) {
			continue
		}
		if crc32.Checksum(payload[:n], crcTable) == binary.LittleEndian.Uint32(rest[i+4:]) {
			return false, nil
		}
	}
	return true, nil
}

func applyRecord(hs HardState, log []Entry, p []byte) (HardState, []Entry, error) {
	d := decoder{b: p[1:]}
	switch p[0] {
	case recBase:
		if log != nil {
			return hs, nil, errors.New("base record not first")
		}
		log = []Entry{{Index: d.u64(), Term: d.u64()}}
	case recHardState:
		hs.Term = d.u64()
		hs.VotedFor = string(d.bytes(int(d.u16())))
	case recEntries:
		if log == nil {
			return hs, nil, errors.New("entries before base record")
		}
		count := d.u32()
		entries := make([]Entry, 0, min(count, 1<<16))
		for range count {
			e := Entry{Index: d.u64(), Term: d.u64(), Type: EntryType(d.u8())}
			e.Data = d.bytes(int(d.u32()))
			if d.err != nil {
				break
			}
			entries = append(entries, e)
		}
		if d.err != nil {
			return hs, nil, d.err
		}
		var err error
		if log, err = appendToLog(log, entries); err != nil {
			return hs, nil, err
		}
	default:
		return hs, nil, fmt.Errorf("unknown record type %d", p[0])
	}
	if d.err == nil && len(d.b) != 0 {
		d.err = errors.New("trailing bytes in record")
	}
	return hs, log, d.err
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if n < 0 || n > len(d.b) {
		d.err = errors.New("record too short")
		return nil
	}
	v := d.b[:n]
	d.b = d.b[n:]
	return v
}

func (d *decoder) u8() uint8 {
	if b := d.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (d *decoder) u16() uint16 {
	if b := d.take(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}

func (d *decoder) u32() uint32 {
	if b := d.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (d *decoder) u64() uint64 {
	if b := d.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

func (d *decoder) bytes(n int) []byte {
	b := d.take(n)
	if b == nil || n == 0 {
		return nil
	}
	return append([]byte(nil), b...)
}

// writeFileAtomic writes data to dir/name via a fsynced temporary file and a
// rename, then fsyncs the directory.
func writeFileAtomic(dir, name string, data []byte) error {
	tmp, err := os.CreateTemp(dir, name+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp %s: %w", name, err)
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("write %s: %w", name, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("fsync %s: %w", name, err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close %s: %w", name, err)
	}
	if err := os.Rename(tmpName, filepath.Join(dir, name)); err != nil {
		cleanup()
		return fmt.Errorf("rename %s: %w", name, err)
	}
	return syncDir(dir)
}

// syncDir makes the names in dir durable.
func syncDir(dir string) error {
	d, err := os.Open(dir) // #nosec G304 -- the storage's own directory
	if err != nil {
		return fmt.Errorf("open dir: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("fsync dir: %w", err)
	}
	return nil
}
