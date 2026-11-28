package record

import (
	"bytes"
	"errors"
	"testing"
)

func TestBuildAndDecode(t *testing.T) {
	recs := []Record{
		{Key: []byte("a"), Value: []byte("one")},
		{Key: nil, Value: []byte("two")},
		{Key: []byte("c"), Value: nil},
		{Key: []byte{}, Value: []byte{}},
	}
	b := Build(1234, recs)
	b.SetBaseOffset(100)
	b.SetLeaderEpoch(7)
	if err := b.Verify(); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if b.BaseOffset() != 100 || b.LeaderEpoch() != 7 || b.Count() != 4 || b.LastOffset() != 103 || b.Timestamp() != 1234 {
		t.Fatalf("header mismatch")
	}
	got, err := b.Records()
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range got {
		if r.Offset != int64(100+i) || !bytes.Equal(r.Key, recs[i].Key) || !bytes.Equal(r.Value, recs[i].Value) {
			t.Fatalf("record %d mismatch: %+v", i, r)
		}
		if (r.Key == nil) != (recs[i].Key == nil) || (r.Value == nil) != (recs[i].Value == nil) {
			t.Fatalf("record %d nil-ness mismatch", i)
		}
	}
}

func TestCRCDetectsCorruption(t *testing.T) {
	b := Build(1, []Record{{Value: []byte("hello world")}})
	for i := 20; i < len(b); i++ {
		c := append(Batch(nil), b...)
		c[i] ^= 0x01
		if err := c.Verify(); !errors.Is(err, ErrCorruptBatch) {
			t.Fatalf("flipping byte %d not detected: %v", i, err)
		}
	}
	// Offset and epoch are outside the CRC on purpose.
	c := append(Batch(nil), b...)
	c.SetBaseOffset(99)
	c.SetLeaderEpoch(3)
	if err := c.Verify(); err != nil {
		t.Fatalf("stamping offset/epoch broke CRC: %v", err)
	}
}

func TestSplit(t *testing.T) {
	a := Build(1, []Record{{Value: []byte("a")}})
	b := Build(1, []Record{{Value: []byte("bb")}})
	buf := append(append(append([]byte{}, a...), b...), b[:10]...)
	bs, err := Split(buf)
	if err != nil || len(bs) != 2 {
		t.Fatalf("split: %d batches, %v", len(bs), err)
	}
}
