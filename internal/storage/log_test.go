package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/MouryaReddy5/distributed-log/record"
)

func mkBatch(ts int64, epoch int32, vals ...string) record.Batch {
	recs := make([]record.Record, len(vals))
	for i, v := range vals {
		recs[i] = record.Record{Key: []byte("k"), Value: []byte(v)}
	}
	b := record.Build(ts, recs)
	b.SetLeaderEpoch(epoch)
	return b
}

func openT(t *testing.T, dir string, cfg Config) *Log {
	t.Helper()
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return l
}

// readAll reads every record from offset `from` to the end of the log.
func readAll(t *testing.T, l *Log, from int64) []record.Record {
	t.Helper()
	var out []record.Record
	off := from
	for off < l.EndOffset() {
		buf, err := l.Read(off, 1<<20, 1<<62)
		if err != nil {
			t.Fatalf("read %d: %v", off, err)
		}
		bs, err := record.Split(buf)
		if err != nil || len(bs) == 0 {
			t.Fatalf("split at %d: %v (%d batches)", off, err, len(bs))
		}
		for _, b := range bs {
			if err := b.Verify(); err != nil {
				t.Fatalf("verify: %v", err)
			}
			rs, _ := b.Records()
			for _, r := range rs {
				if r.Offset >= off {
					out = append(out, r)
				}
			}
			off = b.NextOffset()
		}
	}
	return out
}

func smallCfg() Config {
	return Config{SegmentBytes: 400, Fsync: FsyncNever}
}

func TestAppendReadRoundTripAcrossSegments(t *testing.T) {
	l := openT(t, t.TempDir(), smallCfg())
	defer l.Close()
	var want []string
	for i := 0; i < 50; i++ {
		vals := []string{fmt.Sprintf("v%d-a", i), fmt.Sprintf("v%d-b", i), fmt.Sprintf("v%d-c", i)}
		base, err := l.Append(mkBatch(1, 0, vals...), true)
		if err != nil {
			t.Fatal(err)
		}
		if base != int64(3*i) {
			t.Fatalf("base offset = %d, want %d", base, 3*i)
		}
		want = append(want, vals...)
	}
	if l.NumSegments() < 5 {
		t.Fatalf("expected several segments, got %d", l.NumSegments())
	}
	got := readAll(t, l, 0)
	if len(got) != len(want) {
		t.Fatalf("read %d records, want %d", len(got), len(want))
	}
	for i, r := range got {
		if r.Offset != int64(i) || string(r.Value) != want[i] {
			t.Fatalf("record %d = (%d,%q), want (%d,%q)", i, r.Offset, r.Value, i, want[i])
		}
	}
	// Reading from every single offset returns the batch that contains it.
	for off := int64(0); off < l.EndOffset(); off++ {
		buf, err := l.Read(off, 1, 1<<62)
		if err != nil {
			t.Fatal(err)
		}
		bs, _ := record.Split(buf)
		if len(bs) != 1 {
			t.Fatalf("maxBytes=1 at %d returned %d batches, want exactly 1", off, len(bs))
		}
		if bs[0].BaseOffset() > off || bs[0].LastOffset() < off {
			t.Fatalf("offset %d: got batch [%d,%d]", off, bs[0].BaseOffset(), bs[0].LastOffset())
		}
	}
	// Reopen and read again: data and offsets survive a restart.
	l.Close()
	l2 := openT(t, l.Dir(), smallCfg())
	defer l2.Close()
	if l2.EndOffset() != 150 {
		t.Fatalf("end offset after reopen = %d", l2.EndOffset())
	}
	if got := readAll(t, l2, 0); len(got) != 150 {
		t.Fatalf("after reopen read %d records", len(got))
	}
}

func TestIndexFileMatchesBatches(t *testing.T) {
	l := openT(t, t.TempDir(), Config{SegmentBytes: 1 << 20, Fsync: FsyncNever})
	var positions []int64
	var pos int64
	for i := 0; i < 10; i++ {
		b := mkBatch(1, 0, "a", "b")
		positions = append(positions, pos)
		pos += int64(len(b))
		if _, err := l.Append(b, true); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()
	raw, err := os.ReadFile(filepath.Join(l.Dir(), fmt.Sprintf("%020d.index", 0)))
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != 10*indexEntrySize {
		t.Fatalf("index size %d, want %d", len(raw), 10*indexEntrySize)
	}
	for i := 0; i < 10; i++ {
		rel := binary.BigEndian.Uint32(raw[i*8:])
		p := binary.BigEndian.Uint32(raw[i*8+4:])
		if int64(rel) != int64(2*i) || int64(p) != positions[i] {
			t.Fatalf("entry %d = (%d,%d), want (%d,%d)", i, rel, p, 2*i, positions[i])
		}
	}
}

func TestReadLimits(t *testing.T) {
	l := openT(t, t.TempDir(), Config{SegmentBytes: 1 << 20, Fsync: FsyncNever})
	defer l.Close()
	for i := 0; i < 10; i++ {
		l.Append(mkBatch(1, 0, "x", "y"), true) // offsets 2i, 2i+1
	}
	// maxOffset stops before batches at or beyond it.
	buf, _ := l.Read(0, 1<<20, 6)
	bs, _ := record.Split(buf)
	if len(bs) != 3 || bs[2].NextOffset() != 6 {
		t.Fatalf("maxOffset=6 returned %d batches", len(bs))
	}
	// Reading at the end returns nothing; past the end is an error.
	if buf, err := l.Read(20, 100, 1<<62); err != nil || buf != nil {
		t.Fatalf("read at end: %v %v", buf, err)
	}
	if _, err := l.Read(21, 100, 1<<62); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("read past end: %v", err)
	}
	// maxBytes bounds the response but always returns one batch.
	one := len(mkBatch(1, 0, "x", "y"))
	buf, _ = l.Read(0, 2*one+1, 1<<62)
	if bs, _ := record.Split(buf); len(bs) != 2 {
		t.Fatalf("maxBytes for 2 batches returned %d", len(bs))
	}
}

func appendN(t *testing.T, l *Log, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := l.Append(mkBatch(1, 0, fmt.Sprint(i)), true); err != nil {
			t.Fatal(err)
		}
	}
}

func activeLogPath(l *Log) string { return l.active().logPath }

func TestRecoveryTruncatesTornTail(t *testing.T) {
	for _, cut := range []int64{1, 5, record.HeaderSize, record.HeaderSize + 3} {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			dir := t.TempDir()
			l := openT(t, dir, Config{SegmentBytes: 300, Fsync: FsyncNever})
			appendN(t, l, 20)
			path := activeLogPath(l)
			l.Close()
			st, _ := os.Stat(path)
			// Simulate a torn write: the last batch is only partly on disk.
			last := int64(len(mkBatch(1, 0, "19")))
			if err := os.Truncate(path, st.Size()-last+cut-1); err != nil {
				t.Fatal(err)
			}
			l2 := openT(t, dir, Config{SegmentBytes: 300, Fsync: FsyncNever})
			defer l2.Close()
			if l2.EndOffset() != 19 {
				t.Fatalf("end offset = %d, want 19", l2.EndOffset())
			}
			if l2.Recovery.TruncatedBytes != cut-1 {
				t.Fatalf("truncated %d bytes, want %d", l2.Recovery.TruncatedBytes, cut-1)
			}
			// The log is usable again and the next offset continues from 19.
			base, err := l2.Append(mkBatch(1, 0, "new"), true)
			if err != nil || base != 19 {
				t.Fatalf("append after recovery: base=%d err=%v", base, err)
			}
			if got := readAll(t, l2, 0); len(got) != 20 || string(got[19].Value) != "new" {
				t.Fatalf("after recovery got %d records", len(got))
			}
		})
	}
}

func TestRecoveryTruncatesCorruptTail(t *testing.T) {
	dir := t.TempDir()
	l := openT(t, dir, Config{SegmentBytes: 1 << 20, Fsync: FsyncNever})
	appendN(t, l, 10)
	path := activeLogPath(l)
	l.Close()
	data, _ := os.ReadFile(path)
	one := len(mkBatch(1, 0, "0"))
	// Flip a byte in the payload of the 8th batch (offset 7): CRC must catch it,
	// and everything from that batch on is dropped.
	data[7*one+record.HeaderSize+2] ^= 0xFF
	os.WriteFile(path, data, 0o644)
	l2 := openT(t, dir, Config{SegmentBytes: 1 << 20, Fsync: FsyncNever})
	defer l2.Close()
	if l2.EndOffset() != 7 {
		t.Fatalf("end offset = %d, want 7", l2.EndOffset())
	}
	if got := readAll(t, l2, 0); len(got) != 7 {
		t.Fatalf("read %d records", len(got))
	}
}

func TestRecoveryRebuildsBadIndexOfOldSegment(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{SegmentBytes: 200, Fsync: FsyncNever}
	l := openT(t, dir, cfg)
	appendN(t, l, 30)
	first := l.segs[0].idxPath
	l.Close()
	os.WriteFile(first, []byte("garbage!"), 0o644)
	l2 := openT(t, dir, cfg)
	defer l2.Close()
	if got := readAll(t, l2, 0); len(got) != 30 {
		t.Fatalf("read %d records after index rebuild", len(got))
	}
}

func TestRetentionBySize(t *testing.T) {
	cfg := Config{SegmentBytes: 200, RetentionBytes: 600, Fsync: FsyncNever}
	l := openT(t, t.TempDir(), cfg)
	defer l.Close()
	appendN(t, l, 60)
	before := l.NumSegments()
	// With maxOffset 0 nothing may be deleted (data above the high watermark).
	if n, _ := l.ApplyRetention(time.Now(), 0); n != 0 {
		t.Fatalf("deleted %d segments below maxOffset", n)
	}
	n, err := l.ApplyRetention(time.Now(), l.EndOffset())
	if err != nil || n == 0 {
		t.Fatalf("deleted %d (%v)", n, err)
	}
	if l.NumSegments() != before-n {
		t.Fatal("segment count mismatch")
	}
	if l.Size() > 600+200 {
		t.Fatalf("size after retention %d", l.Size())
	}
	start := l.StartOffset()
	if start == 0 {
		t.Fatal("start offset did not move")
	}
	if _, err := l.Read(start-1, 100, 1<<62); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("read below start: %v", err)
	}
	if got := readAll(t, l, start); int64(len(got)) != 60-start {
		t.Fatalf("read %d records from %d", len(got), start)
	}
}

func TestRetentionByAge(t *testing.T) {
	cfg := Config{SegmentBytes: 200, RetentionAge: time.Hour, Fsync: FsyncNever}
	l := openT(t, t.TempDir(), cfg)
	defer l.Close()
	now := time.Now()
	old := now.Add(-2 * time.Hour).UnixMilli()
	for i := 0; i < 20; i++ {
		l.Append(mkBatch(old, 0, "old"), true)
	}
	oldEnd := l.EndOffset()
	for i := 0; i < 20; i++ {
		l.Append(mkBatch(now.UnixMilli(), 0, "new"), true)
	}
	if _, err := l.ApplyRetention(now, l.EndOffset()); err != nil {
		t.Fatal(err)
	}
	if l.StartOffset() > oldEnd {
		t.Fatalf("deleted new data: start=%d oldEnd=%d", l.StartOffset(), oldEnd)
	}
	for _, r := range readAll(t, l, l.StartOffset()) {
		if string(r.Value) == "old" && r.Offset < l.StartOffset() {
			t.Fatal("old record still readable")
		}
	}
	// Only segments made entirely of old records can go; the segment holding
	// the old/new boundary stays.
	if l.StartOffset() == 0 {
		t.Fatal("nothing was deleted")
	}
}

func TestTruncateToAndEpochs(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{SegmentBytes: 200, Fsync: FsyncNever}
	l := openT(t, dir, cfg)
	for i := 0; i < 10; i++ {
		l.Append(mkBatch(1, 1, "e1"), true) // offsets 0-9, epoch 1
	}
	for i := 0; i < 10; i++ {
		l.Append(mkBatch(1, 3, "e3"), true) // offsets 10-19, epoch 3
	}
	if e, end := l.EndOffsetForEpoch(1); e != 1 || end != 10 {
		t.Fatalf("EndOffsetForEpoch(1) = %d,%d", e, end)
	}
	if e, end := l.EndOffsetForEpoch(2); e != 1 || end != 10 {
		t.Fatalf("EndOffsetForEpoch(2) = %d,%d", e, end)
	}
	if e, end := l.EndOffsetForEpoch(3); e != 3 || end != 20 {
		t.Fatalf("EndOffsetForEpoch(3) = %d,%d", e, end)
	}
	if e, end := l.EndOffsetForEpoch(0); e != -1 || end != 0 {
		t.Fatalf("EndOffsetForEpoch(0) = %d,%d", e, end)
	}
	end, err := l.TruncateTo(12)
	if err != nil || end != 12 {
		t.Fatalf("truncate: %d %v", end, err)
	}
	end, err = l.TruncateTo(8)
	if err != nil || end != 8 {
		t.Fatalf("truncate: %d %v", end, err)
	}
	if l.LatestEpoch() != 1 {
		t.Fatalf("latest epoch after truncating epoch 3 away = %d", l.LatestEpoch())
	}
	base, _ := l.Append(mkBatch(1, 4, "e4"), true)
	if base != 8 {
		t.Fatalf("append after truncate base %d", base)
	}
	l.Close()
	l2 := openT(t, dir, cfg)
	defer l2.Close()
	got := readAll(t, l2, 0)
	if len(got) != 9 || string(got[8].Value) != "e4" {
		t.Fatalf("after reopen got %d records", len(got))
	}
	if eps := l2.Epochs(); len(eps) != 2 || eps[1] != (EpochEntry{4, 8}) {
		t.Fatalf("epochs after reopen = %v", eps)
	}
	// Truncating to before the log start empties the log at that offset.
	if end, _ := l2.TruncateTo(0); end != 0 || l2.EndOffset() != 0 {
		t.Fatalf("full truncate: end=%d", l2.EndOffset())
	}
}

func TestReplicaAppendRequiresContiguousOffsets(t *testing.T) {
	l := openT(t, t.TempDir(), smallCfg())
	defer l.Close()
	b := mkBatch(1, 0, "a")
	b.SetBaseOffset(5)
	if _, err := l.Append(b, false); !errors.Is(err, ErrOffsetMismatch) {
		t.Fatalf("expected offset mismatch, got %v", err)
	}
	b.SetBaseOffset(0)
	if _, err := l.Append(b, false); err != nil {
		t.Fatal(err)
	}
}

func TestFsyncPolicies(t *testing.T) {
	for _, p := range []FsyncPolicy{FsyncEveryBatch, FsyncInterval, FsyncNever} {
		dir := t.TempDir()
		l := openT(t, dir, Config{SegmentBytes: 1 << 20, Fsync: p, FsyncInterval: 5 * time.Millisecond})
		appendN(t, l, 20)
		time.Sleep(20 * time.Millisecond)
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		l2 := openT(t, dir, Config{SegmentBytes: 1 << 20, Fsync: p, FsyncInterval: 5 * time.Millisecond})
		if l2.EndOffset() != 20 {
			t.Fatalf("policy %d: end offset %d", p, l2.EndOffset())
		}
		l2.Close()
	}
}
