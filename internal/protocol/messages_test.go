package protocol

import (
	"reflect"
	"testing"
)

func roundTrip(t *testing.T, in, out Message) {
	t.Helper()
	b := Marshal(in)
	if err := Unmarshal(b, out); err != nil {
		t.Fatalf("%T: %v", in, err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("%T round trip:\n in  %+v\n out %+v", in, in, out)
	}
	// Every truncation of a valid message must fail cleanly, never panic.
	for i := 0; i < len(b); i++ {
		r := NewReader(b[:i])
		out.Decode(r)
	}
}

func TestRoundTrips(t *testing.T) {
	roundTrip(t, &ProduceRequest{Topic: "t", Partition: 3, Acks: -1, TimeoutMs: 100, Records: []byte{1, 2, 3}}, &ProduceRequest{})
	roundTrip(t, &ProduceResponse{Err: NotLeader, BaseOffset: 42}, &ProduceResponse{})
	roundTrip(t, &FetchRequest{ReplicaID: 2, LeaderEpoch: 5, Topic: "t", Partition: 1, Offset: 9, MaxBytes: 10, MaxWaitMs: 20}, &FetchRequest{})
	roundTrip(t, &FetchResponse{HighWatermark: 7, LogStartOffset: 1, Records: []byte("abc")}, &FetchResponse{})
	roundTrip(t, &Metadata{Version: 3, ControllerAddr: "c:1",
		Brokers: []BrokerInfo{{1, "a:1"}, {2, "b:2"}},
		Topics: []TopicMetadata{{Name: "t", Partitions: []PartitionState{
			{Partition: 0, Leader: 1, LeaderEpoch: 2, Version: 4, Replicas: []int32{1, 2}, ISR: []int32{1}},
		}}}}, &Metadata{})
	roundTrip(t, &AlterISRRequest{BrokerID: 1, Topic: "t", Partition: 2, LeaderEpoch: 3, Version: 4, ISR: []int32{1, 2}}, &AlterISRRequest{})
	roundTrip(t, &JoinGroupRequest{Group: "g", MemberID: "m", Topics: []string{"a", "b"}, SessionTimeoutMs: 5, Strategy: "range"}, &JoinGroupRequest{})
	roundTrip(t, &GroupStateResponse{MemberID: "m", Generation: 3, Assignment: []TopicPartition{{"a", 1}}}, &GroupStateResponse{})
	roundTrip(t, &OffsetCommitRequest{Group: "g", MemberID: "m", Generation: 2, Offsets: []PartitionOffset{{TopicPartition{"a", 0}, 5}}}, &OffsetCommitRequest{})
	roundTrip(t, &OffsetsForLeaderEpochResponse{Epoch: 3, EndOffset: 77}, &OffsetsForLeaderEpochResponse{})
}

func TestUnmarshalReturnsErrorCode(t *testing.T) {
	// A server that cannot parse a request replies with just an error code.
	b := Marshal(&ErrorResponse{Err: InvalidRequest})
	var m Metadata
	if err := Unmarshal(b[:2], &m); err != InvalidRequest {
		t.Fatalf("got %v", err)
	}
}

func TestHugeArrayCountRejected(t *testing.T) {
	var w Writer
	w.I32(1 << 30) // claims a billion ints with no bytes behind it
	r := NewReader(w.Bytes())
	if v := r.I32s(); len(v) != 0 || r.Err() == nil {
		t.Fatal("expected malformed error")
	}
}
