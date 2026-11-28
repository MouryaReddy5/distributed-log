// Package storage implements the per-partition commit log: an append-only
// sequence of segment files, each with an offset index, plus a leader-epoch
// cache used by replication to find where a follower's log diverges.
package storage

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MouryaReddy5/distributed-log/record"
)

// FsyncPolicy controls when appended data is forced to stable storage.
type FsyncPolicy int

const (
	// FsyncEveryBatch calls fsync after every appended batch.
	FsyncEveryBatch FsyncPolicy = iota
	// FsyncInterval calls fsync from a background goroutine every Config.FsyncInterval.
	FsyncInterval
	// FsyncNever leaves flushing to the operating system.
	FsyncNever
)

// ParseFsyncPolicy parses "batch", "interval" or "never".
func ParseFsyncPolicy(s string) (FsyncPolicy, error) {
	switch s {
	case "batch":
		return FsyncEveryBatch, nil
	case "interval":
		return FsyncInterval, nil
	case "never":
		return FsyncNever, nil
	}
	return 0, fmt.Errorf("unknown fsync policy %q (want batch, interval or never)", s)
}

// Config configures a Log.
type Config struct {
	SegmentBytes   int64         // roll to a new segment once the active one reaches this size
	RetentionBytes int64         // delete old segments while the log is larger than this (<=0: off)
	RetentionAge   time.Duration // delete segments whose newest batch is older than this (<=0: off)
	Fsync          FsyncPolicy
	FsyncInterval  time.Duration
}

// DefaultConfig returns 64 MiB segments, no retention and fsync every 100ms.
func DefaultConfig() Config {
	return Config{SegmentBytes: 64 << 20, Fsync: FsyncInterval, FsyncInterval: 100 * time.Millisecond}
}

// Errors returned by Log.
var (
	ErrOffsetOutOfRange = errors.New("storage: offset out of range")
	ErrOffsetMismatch   = errors.New("storage: batch base offset does not match log end offset")
	ErrClosed           = errors.New("storage: log closed")
)

// EpochEntry records that leader epoch Epoch started at offset StartOffset.
type EpochEntry struct {
	Epoch       int32
	StartOffset int64
}

// RecoveryInfo describes what Open had to repair.
type RecoveryInfo struct {
	TruncatedBytes int64 // bytes dropped from the tail of the active segment
	DroppedSegs    int   // segments dropped because they did not follow on from the previous one
}

// Log is a partition's commit log. It is safe for concurrent use.
type Log struct {
	mu       sync.RWMutex
	dir      string
	cfg      Config
	segs     []*segment
	epochs   []EpochEntry
	closed   bool
	dirty    bool
	stop     chan struct{}
	wg       sync.WaitGroup
	Recovery RecoveryInfo
}

const epochFile = "leader-epoch-checkpoint"

// Open opens (or creates) the log in dir, recovering the active segment.
func Open(dir string, cfg Config) (*Log, error) {
	if cfg.SegmentBytes <= 0 {
		cfg.SegmentBytes = DefaultConfig().SegmentBytes
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []int64
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") {
			continue
		}
		b, err := strconv.ParseInt(strings.TrimSuffix(name, ".log"), 10, 64)
		if err != nil {
			continue
		}
		bases = append(bases, b)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })

	l := &Log{dir: dir, cfg: cfg, stop: make(chan struct{})}
	lastRecovered := true
	for i, b := range bases {
		active := i == len(bases)-1
		s, truncated, err := openSegment(dir, b, active)
		if err != nil {
			l.closeSegments()
			return nil, fmt.Errorf("open segment %d: %w", b, err)
		}
		l.Recovery.TruncatedBytes += truncated
		if n := len(l.segs); n > 0 && l.segs[n-1].next != s.base {
			// A gap or overlap between segments: keep the consistent prefix only.
			s.remove()
			for _, rb := range bases[i+1:] {
				lp, ip := segmentPaths(dir, rb)
				os.Remove(lp)
				os.Remove(ip)
			}
			l.Recovery.DroppedSegs += len(bases) - i
			lastRecovered = false
			break
		}
		l.segs = append(l.segs, s)
	}
	if len(l.segs) == 0 {
		s, err := createSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		l.segs = []*segment{s}
	} else if !lastRecovered {
		// The last kept segment was not scanned as the active one (segments after
		// it were dropped); recover it now.
		t, err := l.active().scan(true)
		if err != nil {
			l.closeSegments()
			return nil, err
		}
		l.Recovery.TruncatedBytes += t
	}
	if err := l.loadEpochs(); err != nil {
		l.closeSegments()
		return nil, err
	}
	if cfg.Fsync == FsyncInterval && cfg.FsyncInterval > 0 {
		l.wg.Add(1)
		go l.syncLoop()
	}
	return l, nil
}

func (l *Log) active() *segment { return l.segs[len(l.segs)-1] }

func (l *Log) syncLoop() {
	defer l.wg.Done()
	t := time.NewTicker(l.cfg.FsyncInterval)
	defer t.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-t.C:
			// fsync outside the lock so appends and reads are not blocked for
			// the duration of the flush (fsync on macOS uses F_FULLFSYNC and
			// can take tens of milliseconds). A concurrent roll, truncation or
			// close only makes this sync redundant or return an error.
			l.mu.Lock()
			var s *segment
			if !l.closed && l.dirty {
				s = l.active()
				l.dirty = false
			}
			l.mu.Unlock()
			if s != nil {
				_ = s.sync()
			}
		}
	}
}

// Dir returns the directory holding the log.
func (l *Log) Dir() string { return l.dir }

// EndOffset returns the log end offset (LEO): the offset the next record will get.
func (l *Log) EndOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.active().next
}

// StartOffset returns the first offset still in the log.
func (l *Log) StartOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segs[0].base
}

// Size returns the total size of all segment files in bytes.
func (l *Log) Size() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var n int64
	for _, s := range l.segs {
		n += s.size
	}
	return n
}

// NumSegments returns the number of segments.
func (l *Log) NumSegments() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.segs)
}

// Append appends a batch. If assignOffsets is true (leader path) the batch's
// base offset is stamped with the current end offset; otherwise (follower
// path) the batch must already carry base offset == end offset. It returns the
// batch's base offset. The batch's leader epoch is recorded in the epoch cache
// if it is newer than the latest known epoch.
func (l *Log) Append(b record.Batch, assignOffsets bool) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	act := l.active()
	if assignOffsets {
		b.SetBaseOffset(act.next)
	} else if b.BaseOffset() != act.next {
		return 0, fmt.Errorf("%w: batch %d, log end %d", ErrOffsetMismatch, b.BaseOffset(), act.next)
	}
	if e := b.LeaderEpoch(); len(l.epochs) == 0 || e > l.epochs[len(l.epochs)-1].Epoch {
		if err := l.assignEpochLocked(e, act.next); err != nil {
			return 0, err
		}
	}
	if act.size > 0 && act.size+int64(len(b)) > l.cfg.SegmentBytes {
		if err := act.sync(); err != nil {
			return 0, err
		}
		ns, err := createSegment(l.dir, act.next)
		if err != nil {
			return 0, err
		}
		l.segs = append(l.segs, ns)
		act = ns
	}
	base := b.BaseOffset()
	if err := act.append(b); err != nil {
		return 0, err
	}
	switch l.cfg.Fsync {
	case FsyncEveryBatch:
		if err := act.log.Sync(); err != nil {
			return 0, err
		}
	case FsyncInterval:
		l.dirty = true
	}
	return base, nil
}

// Read returns whole batches starting with the batch that contains offset,
// up to roughly maxBytes (at least one batch is always returned if any is
// available) and never including a batch whose base offset is >= maxOffset.
// It returns nil when offset == end offset (nothing new yet).
func (l *Log) Read(offset int64, maxBytes int, maxOffset int64) ([]byte, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, ErrClosed
	}
	end := l.active().next
	if offset < l.segs[0].base || offset > end {
		return nil, fmt.Errorf("%w: %d not in [%d, %d]", ErrOffsetOutOfRange, offset, l.segs[0].base, end)
	}
	if offset == end || offset >= maxOffset {
		return nil, nil
	}
	i := sort.Search(len(l.segs), func(i int) bool { return l.segs[i].base > offset }) - 1
	for ; i < len(l.segs); i++ {
		s := l.segs[i]
		if offset >= s.next {
			continue // offset is past this (possibly empty) segment
		}
		return s.read(offset, maxBytes, maxOffset)
	}
	return nil, nil
}

// TruncateTo removes every record with offset >= offset. If offset falls in the
// middle of a batch the whole batch is removed. It returns the new end offset.
func (l *Log) TruncateTo(offset int64) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	if offset >= l.active().next {
		return l.active().next, nil
	}
	if offset <= l.segs[0].base {
		return offset, l.resetLocked(offset)
	}
	// Remove whole segments at or after offset.
	for len(l.segs) > 1 && l.active().base >= offset {
		if err := l.active().remove(); err != nil {
			return 0, err
		}
		l.segs = l.segs[:len(l.segs)-1]
	}
	act := l.active()
	if i := act.lookup(offset); i >= 0 && offset < act.next {
		if err := act.truncateAt(i); err != nil {
			return 0, err
		}
	}
	if err := act.sync(); err != nil {
		return 0, err
	}
	newEnd := act.next
	if err := l.truncateEpochsLocked(newEnd); err != nil {
		return 0, err
	}
	return newEnd, nil
}

// Reset deletes all data and restarts the log, empty, at offset. A follower
// uses it when the leader has already deleted the offsets it would need.
func (l *Log) Reset(offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	return l.resetLocked(offset)
}

// resetLocked deletes everything and starts an empty log at offset.
func (l *Log) resetLocked(offset int64) error {
	for _, s := range l.segs {
		if err := s.remove(); err != nil {
			return err
		}
	}
	s, err := createSegment(l.dir, offset)
	if err != nil {
		return err
	}
	l.segs = []*segment{s}
	return l.truncateEpochsLocked(offset)
}

// ApplyRetention deletes old segments according to the retention settings.
// The active segment is never deleted, and neither is any segment containing
// offsets >= maxOffset (the caller passes the high watermark so that
// uncommitted data is never removed). It returns the number of segments deleted.
func (l *Log) ApplyRetention(now time.Time, maxOffset int64) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	var total int64
	for _, s := range l.segs {
		total += s.size
	}
	deleted := 0
	for len(l.segs) > 1 {
		old := l.segs[0]
		if old.next > maxOffset {
			break
		}
		bySize := l.cfg.RetentionBytes > 0 && total > l.cfg.RetentionBytes
		byAge := l.cfg.RetentionAge > 0 && old.maxTS > 0 &&
			now.Sub(time.UnixMilli(old.maxTS)) > l.cfg.RetentionAge
		if !bySize && !byAge {
			break
		}
		if err := old.remove(); err != nil {
			return deleted, err
		}
		total -= old.size
		l.segs = l.segs[1:]
		deleted++
	}
	return deleted, nil
}

// Sync flushes the active segment to stable storage.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	l.dirty = false
	return l.active().sync()
}

// Close stops background work and closes all files. It does not fsync, so
// closing behaves like a process crash as far as un-synced data is concerned
// (the data is still in the OS page cache).
func (l *Log) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.stop)
	l.mu.Unlock()
	l.wg.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closeSegments()
}

func (l *Log) closeSegments() error {
	var first error
	for _, s := range l.segs {
		if err := s.close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// ---- leader epoch cache ----

// LatestEpoch returns the newest leader epoch in the log, or -1.
func (l *Log) LatestEpoch() int32 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.epochs) == 0 {
		return -1
	}
	return l.epochs[len(l.epochs)-1].Epoch
}

// Epochs returns a copy of the epoch cache.
func (l *Log) Epochs() []EpochEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return append([]EpochEntry(nil), l.epochs...)
}

// EndOffsetForEpoch returns the largest epoch <= epoch present in the cache
// and the offset just past the last record written in that epoch (the start
// offset of the next epoch, or the log end offset if it is the latest). If no
// such epoch exists it returns (-1, log start offset).
func (l *Log) EndOffsetForEpoch(epoch int32) (int32, int64) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	i := sort.Search(len(l.epochs), func(i int) bool { return l.epochs[i].Epoch > epoch }) - 1
	if i < 0 {
		return -1, l.segs[0].base
	}
	if i+1 < len(l.epochs) {
		return l.epochs[i].Epoch, l.epochs[i+1].StartOffset
	}
	return l.epochs[i].Epoch, l.active().next
}

// AssignEpoch records that epoch starts at the current end offset. A new
// leader calls this when it takes over so that it can answer epoch queries
// before it has appended anything.
func (l *Log) AssignEpoch(epoch int32) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if n := len(l.epochs); n > 0 && l.epochs[n-1].Epoch >= epoch {
		return nil
	}
	return l.assignEpochLocked(epoch, l.active().next)
}

func (l *Log) assignEpochLocked(epoch int32, start int64) error {
	// Drop any entry that starts at or after this one (it can only be an
	// entry assigned on election with no records behind it).
	for n := len(l.epochs); n > 0 && l.epochs[n-1].StartOffset >= start; n = len(l.epochs) {
		l.epochs = l.epochs[:n-1]
	}
	l.epochs = append(l.epochs, EpochEntry{Epoch: epoch, StartOffset: start})
	return l.writeEpochsLocked()
}

func (l *Log) truncateEpochsLocked(end int64) error {
	n := len(l.epochs)
	for n > 0 && l.epochs[n-1].StartOffset >= end {
		n--
	}
	if n == len(l.epochs) {
		return nil
	}
	l.epochs = l.epochs[:n]
	return l.writeEpochsLocked()
}

func (l *Log) writeEpochsLocked() error {
	var sb strings.Builder
	for _, e := range l.epochs {
		fmt.Fprintf(&sb, "%d %d\n", e.Epoch, e.StartOffset)
	}
	return writeFileAtomic(filepath.Join(l.dir, epochFile), []byte(sb.String()))
}

func (l *Log) loadEpochs() error {
	f, err := os.Open(filepath.Join(l.dir, epochFile))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var e EpochEntry
		if _, err := fmt.Sscanf(sc.Text(), "%d %d", &e.Epoch, &e.StartOffset); err != nil {
			continue
		}
		l.epochs = append(l.epochs, e)
	}
	// Entries past the recovered end of the log describe data that is gone.
	end := l.active().next
	n := len(l.epochs)
	for n > 0 && l.epochs[n-1].StartOffset >= end && end > l.segs[0].base {
		n--
	}
	if end == l.segs[0].base {
		n = 0
	}
	if n != len(l.epochs) {
		l.epochs = l.epochs[:n]
		return l.writeEpochsLocked()
	}
	return sc.Err()
}

// writeFileAtomic writes data to path via a temp file, fsync and rename.
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// WriteFileAtomic is exported for other packages that persist small state files.
func WriteFileAtomic(path string, data []byte) error { return writeFileAtomic(path, data) }
