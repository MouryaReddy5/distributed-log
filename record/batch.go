// Package record defines the record batch, the unit that is written to disk,
// sent over the wire and replicated. The same bytes are used in all three
// places, so the broker never re-encodes records.
//
// Batch layout (big endian):
//
//	offset  size  field
//	0       8     baseOffset   offset of the first record (set by the leader)
//	8       4     length       number of bytes that follow this field
//	12      4     leaderEpoch  epoch of the leader that appended it (set by the leader)
//	16      4     crc          CRC-32C of every byte after this field
//	20      8     timestamp    milliseconds since the Unix epoch (set by the producer)
//	28      4     count        number of records
//	32      ...   records      count x { keyLen int32, key, valueLen int32, value }
//
// keyLen/valueLen of -1 mean a nil key/value. The CRC deliberately excludes
// baseOffset and leaderEpoch so the leader can stamp them without recomputing
// the checksum (Kafka does the same).
package record

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// HeaderSize is the fixed size of a batch header in bytes.
const HeaderSize = 32

// MaxBatchSize bounds a single batch; anything larger is treated as corrupt.
const MaxBatchSize = 64 << 20

const (
	offBaseOffset = 0
	offLength     = 8
	offEpoch      = 12
	offCRC        = 16
	offTimestamp  = 20
	offCount      = 28
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Errors returned when parsing batches.
var (
	ErrShortBatch   = errors.New("record: incomplete batch")
	ErrCorruptBatch = errors.New("record: corrupt batch")
)

// Record is a single key/value message. Offset and Timestamp are filled in
// when records are decoded from a batch.
type Record struct {
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
}

// Batch is an encoded record batch.
type Batch []byte

// Build encodes records into a new batch with baseOffset 0 and epoch 0.
func Build(timestampMs int64, recs []Record) Batch {
	size := HeaderSize
	for _, r := range recs {
		size += 8 + len(r.Key) + len(r.Value)
	}
	b := make([]byte, size)
	binary.BigEndian.PutUint32(b[offLength:], uint32(size-12))
	binary.BigEndian.PutUint64(b[offTimestamp:], uint64(timestampMs))
	binary.BigEndian.PutUint32(b[offCount:], uint32(len(recs)))
	p := HeaderSize
	for _, r := range recs {
		p = putBytes(b, p, r.Key)
		p = putBytes(b, p, r.Value)
	}
	binary.BigEndian.PutUint32(b[offCRC:], crc32.Checksum(b[offTimestamp:], castagnoli))
	return Batch(b)
}

func putBytes(b []byte, p int, v []byte) int {
	if v == nil {
		binary.BigEndian.PutUint32(b[p:], 0xFFFFFFFF)
		return p + 4
	}
	binary.BigEndian.PutUint32(b[p:], uint32(len(v)))
	copy(b[p+4:], v)
	return p + 4 + len(v)
}

// BaseOffset returns the offset of the first record.
func (b Batch) BaseOffset() int64 { return int64(binary.BigEndian.Uint64(b[offBaseOffset:])) }

// SetBaseOffset stamps the base offset.
func (b Batch) SetBaseOffset(o int64) { binary.BigEndian.PutUint64(b[offBaseOffset:], uint64(o)) }

// LeaderEpoch returns the epoch of the leader that appended the batch.
func (b Batch) LeaderEpoch() int32 { return int32(binary.BigEndian.Uint32(b[offEpoch:])) }

// SetLeaderEpoch stamps the leader epoch.
func (b Batch) SetLeaderEpoch(e int32) { binary.BigEndian.PutUint32(b[offEpoch:], uint32(e)) }

// Count returns the number of records in the batch.
func (b Batch) Count() int32 { return int32(binary.BigEndian.Uint32(b[offCount:])) }

// Timestamp returns the producer timestamp in milliseconds.
func (b Batch) Timestamp() int64 { return int64(binary.BigEndian.Uint64(b[offTimestamp:])) }

// LastOffset returns the offset of the last record in the batch.
func (b Batch) LastOffset() int64 { return b.BaseOffset() + int64(b.Count()) - 1 }

// NextOffset returns the offset just past the batch.
func (b Batch) NextOffset() int64 { return b.BaseOffset() + int64(b.Count()) }

// Size returns the total encoded size in bytes.
func (b Batch) Size() int { return len(b) }

// SizeFromHeader reads the total batch size from a header prefix (at least 12 bytes).
func SizeFromHeader(h []byte) (int, error) {
	if len(h) < 12 {
		return 0, ErrShortBatch
	}
	n := int(int32(binary.BigEndian.Uint32(h[offLength:])))
	if n < HeaderSize-12 || n > MaxBatchSize {
		return 0, fmt.Errorf("%w: length %d", ErrCorruptBatch, n)
	}
	return n + 12, nil
}

// Verify checks the length field, the CRC and that the records parse.
func (b Batch) Verify() error {
	if len(b) < HeaderSize {
		return ErrShortBatch
	}
	n, err := SizeFromHeader(b)
	if err != nil {
		return err
	}
	if n != len(b) {
		return fmt.Errorf("%w: length field %d, have %d bytes", ErrCorruptBatch, n, len(b))
	}
	want := binary.BigEndian.Uint32(b[offCRC:])
	if got := crc32.Checksum(b[offTimestamp:], castagnoli); got != want {
		return fmt.Errorf("%w: crc mismatch", ErrCorruptBatch)
	}
	if b.Count() <= 0 {
		return fmt.Errorf("%w: record count %d", ErrCorruptBatch, b.Count())
	}
	_, err = b.Records()
	return err
}

// Records decodes all records in the batch.
func (b Batch) Records() ([]Record, error) {
	cnt := int(b.Count())
	if cnt < 0 || cnt > len(b) {
		return nil, ErrCorruptBatch
	}
	out := make([]Record, 0, cnt)
	base, ts := b.BaseOffset(), b.Timestamp()
	p := HeaderSize
	for i := 0; i < cnt; i++ {
		var k, v []byte
		var ok bool
		if k, p, ok = getBytes(b, p); !ok {
			return nil, ErrCorruptBatch
		}
		if v, p, ok = getBytes(b, p); !ok {
			return nil, ErrCorruptBatch
		}
		out = append(out, Record{Offset: base + int64(i), Timestamp: ts, Key: k, Value: v})
	}
	if p != len(b) {
		return nil, ErrCorruptBatch
	}
	return out, nil
}

func getBytes(b []byte, p int) ([]byte, int, bool) {
	if p+4 > len(b) {
		return nil, p, false
	}
	n := int32(binary.BigEndian.Uint32(b[p:]))
	p += 4
	if n == -1 {
		return nil, p, true
	}
	if n < 0 || p+int(n) > len(b) {
		return nil, p, false
	}
	return b[p : p+int(n)], p + int(n), true
}

// Split walks a buffer of concatenated batches. A trailing partial batch is
// ignored (fetch responses may be cut at maxBytes); a malformed length field
// returns an error.
func Split(buf []byte) ([]Batch, error) {
	var out []Batch
	for len(buf) >= HeaderSize {
		n, err := SizeFromHeader(buf)
		if err != nil {
			return out, err
		}
		if n > len(buf) {
			break
		}
		out = append(out, Batch(buf[:n]))
		buf = buf[n:]
	}
	return out, nil
}
