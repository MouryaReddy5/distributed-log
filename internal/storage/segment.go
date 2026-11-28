package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/MouryaReddy5/distributed-log/record"
)

// indexEntrySize is the size of one offset-index entry on disk:
// relative offset (uint32) followed by file position (uint32).
const indexEntrySize = 8

// indexEntry maps the base offset of a batch (relative to the segment base)
// to the byte position of that batch in the segment's .log file. There is one
// entry per batch.
type indexEntry struct {
	rel uint32
	pos uint32
}

// segment is one .log file plus its .index file.
type segment struct {
	base    int64 // offset of the first record that may live in this segment
	next    int64 // offset after the last record in this segment
	size    int64 // bytes in the .log file
	maxTS   int64 // largest batch timestamp seen, for time-based retention
	log     *os.File
	idx     *os.File
	index   []indexEntry
	logPath string
	idxPath string
}

func segmentPaths(dir string, base int64) (string, string) {
	name := fmt.Sprintf("%020d", base)
	return filepath.Join(dir, name+".log"), filepath.Join(dir, name+".index")
}

// createSegment creates a new, empty segment starting at base.
func createSegment(dir string, base int64) (*segment, error) {
	lp, ip := segmentPaths(dir, base)
	lf, err := os.OpenFile(lp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	xf, err := os.OpenFile(ip, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		lf.Close()
		return nil, err
	}
	return &segment{base: base, next: base, log: lf, idx: xf, logPath: lp, idxPath: ip}, nil
}

// openSegment opens an existing segment. If recover is true (the active
// segment) every batch is scanned and CRC-checked and a torn or corrupt tail
// is truncated; the index is rebuilt from the scan. Otherwise the index file is
// trusted if its last entry points at a valid batch header, and rebuilt by a
// header-only scan if not.
func openSegment(dir string, base int64, recover bool) (*segment, int64, error) {
	lp, ip := segmentPaths(dir, base)
	lf, err := os.OpenFile(lp, os.O_RDWR, 0o644)
	if err != nil {
		return nil, 0, err
	}
	xf, err := os.OpenFile(ip, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		lf.Close()
		return nil, 0, err
	}
	st, err := lf.Stat()
	if err != nil {
		lf.Close()
		xf.Close()
		return nil, 0, err
	}
	s := &segment{base: base, next: base, size: st.Size(), log: lf, idx: xf, logPath: lp, idxPath: ip}
	if !recover && s.loadIndex() == nil {
		return s, 0, nil
	}
	truncated, err := s.scan(recover)
	if err != nil {
		s.close()
		return nil, 0, err
	}
	return s, truncated, nil
}

// loadIndex reads the .index file and checks that it is consistent with the
// .log file.
func (s *segment) loadIndex() error {
	buf, err := io.ReadAll(io.NewSectionReader(s.idx, 0, 1<<40))
	if err != nil {
		return err
	}
	n := len(buf) / indexEntrySize
	if n == 0 {
		if s.size == 0 {
			return nil
		}
		return errors.New("empty index for non-empty segment")
	}
	idx := make([]indexEntry, n)
	for i := 0; i < n; i++ {
		idx[i] = indexEntry{
			rel: binary.BigEndian.Uint32(buf[i*8:]),
			pos: binary.BigEndian.Uint32(buf[i*8+4:]),
		}
		if i > 0 && (idx[i].rel <= idx[i-1].rel || idx[i].pos <= idx[i-1].pos) {
			return errors.New("index not monotonic")
		}
	}
	last := idx[n-1]
	hdr := make([]byte, record.HeaderSize)
	if _, err := s.log.ReadAt(hdr, int64(last.pos)); err != nil {
		return err
	}
	b := record.Batch(hdr)
	sz, err := record.SizeFromHeader(hdr)
	if err != nil {
		return err
	}
	if b.BaseOffset() != s.base+int64(last.rel) || int64(last.pos)+int64(sz) != s.size {
		return errors.New("index does not match log")
	}
	s.index = idx
	s.next = b.NextOffset()
	s.maxTS = b.Timestamp()
	return nil
}

// scan walks the batches in the .log file, rebuilding the index. With verify
// set it also checks CRCs and offset contiguity and truncates the file at the
// first bad batch. It returns the number of bytes truncated.
func (s *segment) scan(verify bool) (int64, error) {
	s.index = s.index[:0]
	s.next = s.base
	s.maxTS = 0
	var pos int64
	hdr := make([]byte, record.HeaderSize)
	for pos < s.size {
		if s.size-pos < record.HeaderSize {
			break
		}
		if _, err := s.log.ReadAt(hdr, pos); err != nil {
			break
		}
		sz, err := record.SizeFromHeader(hdr)
		if err != nil || pos+int64(sz) > s.size {
			break
		}
		hb := record.Batch(hdr)
		if hb.BaseOffset() != s.next || hb.Count() <= 0 {
			break
		}
		if verify {
			full := make([]byte, sz)
			if _, err := s.log.ReadAt(full, pos); err != nil {
				break
			}
			if record.Batch(full).Verify() != nil {
				break
			}
		}
		s.index = append(s.index, indexEntry{rel: uint32(hb.BaseOffset() - s.base), pos: uint32(pos)})
		s.next = hb.NextOffset()
		if ts := hb.Timestamp(); ts > s.maxTS {
			s.maxTS = ts
		}
		pos += int64(sz)
	}
	truncated := s.size - pos
	if truncated > 0 {
		if err := s.log.Truncate(pos); err != nil {
			return 0, err
		}
		s.size = pos
	}
	return truncated, s.rewriteIndex()
}

// rewriteIndex writes the in-memory index to the .index file.
func (s *segment) rewriteIndex() error {
	buf := make([]byte, len(s.index)*indexEntrySize)
	for i, e := range s.index {
		binary.BigEndian.PutUint32(buf[i*8:], e.rel)
		binary.BigEndian.PutUint32(buf[i*8+4:], e.pos)
	}
	if err := s.idx.Truncate(0); err != nil {
		return err
	}
	if len(buf) > 0 {
		if _, err := s.idx.WriteAt(buf, 0); err != nil {
			return err
		}
	}
	return nil
}

// append writes one batch whose base offset must equal s.next.
func (s *segment) append(b record.Batch) error {
	if _, err := s.log.WriteAt(b, s.size); err != nil {
		return err
	}
	var e [indexEntrySize]byte
	rel := uint32(b.BaseOffset() - s.base)
	binary.BigEndian.PutUint32(e[0:], rel)
	binary.BigEndian.PutUint32(e[4:], uint32(s.size))
	if _, err := s.idx.WriteAt(e[:], int64(len(s.index))*indexEntrySize); err != nil {
		// Roll the log write back so the file and index stay consistent.
		_ = s.log.Truncate(s.size)
		return err
	}
	s.index = append(s.index, indexEntry{rel: rel, pos: uint32(s.size)})
	s.size += int64(len(b))
	s.next = b.NextOffset()
	if ts := b.Timestamp(); ts > s.maxTS {
		s.maxTS = ts
	}
	return nil
}

// lookup returns the index of the entry for the batch containing offset, i.e.
// the last entry whose base offset is <= offset.
func (s *segment) lookup(offset int64) int {
	rel := offset - s.base
	i := sort.Search(len(s.index), func(i int) bool { return int64(s.index[i].rel) > rel })
	return i - 1
}

// read returns whole batches starting with the one containing offset, up to
// maxBytes (but always at least one batch), stopping before any batch whose
// base offset is >= maxOffset.
func (s *segment) read(offset int64, maxBytes int, maxOffset int64) ([]byte, error) {
	i := s.lookup(offset)
	if i < 0 {
		return nil, nil
	}
	pos := int64(s.index[i].pos)
	if s.base+int64(s.index[i].rel) >= maxOffset {
		return nil, nil
	}
	var end int64
	if i+1 < len(s.index) {
		end = int64(s.index[i+1].pos)
	} else {
		end = s.size
	}
	// Extend to as many following batches as fit in maxBytes and are below maxOffset.
	for j := i + 1; j < len(s.index); j++ {
		if s.base+int64(s.index[j].rel) >= maxOffset {
			break
		}
		var e int64
		if j+1 < len(s.index) {
			e = int64(s.index[j+1].pos)
		} else {
			e = s.size
		}
		if e-pos > int64(maxBytes) {
			break
		}
		end = e
	}
	buf := make([]byte, end-pos)
	if _, err := s.log.ReadAt(buf, pos); err != nil {
		return nil, err
	}
	return buf, nil
}

// truncateAt drops the batch at index entry i and everything after it.
func (s *segment) truncateAt(i int) error {
	if i >= len(s.index) {
		return nil
	}
	pos := int64(s.index[i].pos)
	newNext := s.base + int64(s.index[i].rel)
	if err := s.log.Truncate(pos); err != nil {
		return err
	}
	s.index = s.index[:i]
	if err := s.idx.Truncate(int64(i) * indexEntrySize); err != nil {
		return err
	}
	s.size = pos
	s.next = newNext
	s.maxTS = 0
	if i > 0 {
		hdr := make([]byte, record.HeaderSize)
		if _, err := s.log.ReadAt(hdr, int64(s.index[i-1].pos)); err == nil {
			s.maxTS = record.Batch(hdr).Timestamp()
		}
	}
	return nil
}

func (s *segment) sync() error {
	if err := s.log.Sync(); err != nil {
		return err
	}
	return s.idx.Sync()
}

func (s *segment) close() error {
	err1 := s.log.Close()
	err2 := s.idx.Close()
	if err1 != nil {
		return err1
	}
	return err2
}

func (s *segment) remove() error {
	s.close()
	if err := os.Remove(s.logPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := os.Remove(s.idxPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
