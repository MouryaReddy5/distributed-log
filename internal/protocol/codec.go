// Package protocol defines the binary wire protocol: API keys, error codes and
// the request/response messages, with hand-written big-endian encoding.
//
// Primitive encodings:
//
//	int8/int16/int32/int64  fixed width, big endian
//	string                  int16 length + UTF-8 bytes
//	bytes                   int32 length (-1 = nil) + raw bytes
//	array                   int32 count + elements
package protocol

import (
	"encoding/binary"
	"errors"
)

// Writer appends encoded primitives to a buffer.
type Writer struct{ buf []byte }

// Bytes returns the encoded bytes.
func (w *Writer) Bytes() []byte { return w.buf }

func (w *Writer) I8(v int8)   { w.buf = append(w.buf, byte(v)) }
func (w *Writer) I16(v int16) { w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(v)) }
func (w *Writer) I32(v int32) { w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(v)) }
func (w *Writer) I64(v int64) { w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(v)) }

// Str writes a string with an int16 length prefix.
func (w *Writer) Str(s string) {
	w.I16(int16(len(s)))
	w.buf = append(w.buf, s...)
}

// Raw writes bytes with an int32 length prefix (-1 for nil).
func (w *Writer) Raw(b []byte) {
	if b == nil {
		w.I32(-1)
		return
	}
	w.I32(int32(len(b)))
	w.buf = append(w.buf, b...)
}

// I32s writes an int32 array.
func (w *Writer) I32s(v []int32) {
	w.I32(int32(len(v)))
	for _, x := range v {
		w.I32(x)
	}
}

// Strs writes a string array.
func (w *Writer) Strs(v []string) {
	w.I32(int32(len(v)))
	for _, x := range v {
		w.Str(x)
	}
}

// ErrMalformed is returned when a message cannot be decoded.
var ErrMalformed = errors.New("protocol: malformed message")

// Reader decodes primitives; the first error sticks and later reads return zero values.
type Reader struct {
	buf []byte
	err error
}

// NewReader returns a Reader over b.
func NewReader(b []byte) *Reader { return &Reader{buf: b} }

// Err returns the first decoding error.
func (r *Reader) Err() error { return r.err }

func (r *Reader) need(n int) bool {
	if r.err != nil {
		return false
	}
	if len(r.buf) < n {
		r.err = ErrMalformed
		return false
	}
	return true
}

func (r *Reader) I8() int8 {
	if !r.need(1) {
		return 0
	}
	v := int8(r.buf[0])
	r.buf = r.buf[1:]
	return v
}

func (r *Reader) I16() int16 {
	if !r.need(2) {
		return 0
	}
	v := int16(binary.BigEndian.Uint16(r.buf))
	r.buf = r.buf[2:]
	return v
}

func (r *Reader) I32() int32 {
	if !r.need(4) {
		return 0
	}
	v := int32(binary.BigEndian.Uint32(r.buf))
	r.buf = r.buf[4:]
	return v
}

func (r *Reader) I64() int64 {
	if !r.need(8) {
		return 0
	}
	v := int64(binary.BigEndian.Uint64(r.buf))
	r.buf = r.buf[8:]
	return v
}

func (r *Reader) Str() string {
	n := int(r.I16())
	if n < 0 || !r.need(n) {
		if n < 0 {
			r.err = ErrMalformed
		}
		return ""
	}
	s := string(r.buf[:n])
	r.buf = r.buf[n:]
	return s
}

// Raw reads length-prefixed bytes. The returned slice aliases the input buffer.
func (r *Reader) Raw() []byte {
	n := int(r.I32())
	if n == -1 {
		return nil
	}
	if n < 0 || !r.need(n) {
		if n < 0 {
			r.err = ErrMalformed
		}
		return nil
	}
	b := r.buf[:n:n]
	r.buf = r.buf[n:]
	return b
}

// count reads an array length and sanity-checks it against the remaining
// bytes (each element is at least minElem bytes).
func (r *Reader) count(minElem int) int {
	n := int(r.I32())
	if r.err != nil {
		return 0
	}
	if n < 0 || n*minElem > len(r.buf) {
		r.err = ErrMalformed
		return 0
	}
	return n
}

func (r *Reader) I32s() []int32 {
	n := r.count(4)
	out := make([]int32, n)
	for i := range out {
		out[i] = r.I32()
	}
	return out
}

func (r *Reader) Strs() []string {
	n := r.count(2)
	out := make([]string, n)
	for i := range out {
		out[i] = r.Str()
	}
	return out
}

// Message is implemented by every request and response.
type Message interface {
	Encode(w *Writer)
	Decode(r *Reader)
}

// Marshal encodes m.
func Marshal(m Message) []byte {
	var w Writer
	m.Encode(&w)
	return w.Bytes()
}

// Unmarshal decodes b into m. Every response starts with an int16 error code;
// if decoding fails but that code is non-zero, the error code is returned
// (servers send just the code when they cannot parse a request).
func Unmarshal(b []byte, m Message) error {
	r := NewReader(b)
	m.Decode(r)
	if r.err != nil {
		if len(b) >= 2 {
			if c := Code(int16(binary.BigEndian.Uint16(b))); c != None {
				return c
			}
		}
		return r.err
	}
	return nil
}
