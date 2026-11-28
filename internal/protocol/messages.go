package protocol

import "fmt"

// API keys.
const (
	APIProduce               int16 = 0
	APIFetch                 int16 = 1
	APIListOffsets           int16 = 2
	APIMetadata              int16 = 3
	APIOffsetsForLeaderEpoch int16 = 4

	APICreateTopic     int16 = 10
	APIBrokerHeartbeat int16 = 11
	APIAlterISR        int16 = 12

	APIJoinGroup      int16 = 20
	APIGroupHeartbeat int16 = 21
	APILeaveGroup     int16 = 22
	APIOffsetCommit   int16 = 23
	APIOffsetFetch    int16 = 24
)

// Code is a protocol error code. It implements error.
type Code int16

// Error codes.
const (
	None                    Code = 0
	Unknown                 Code = 1
	InvalidRequest          Code = 2
	UnknownTopicOrPartition Code = 3
	NotLeader               Code = 4
	OffsetOutOfRange        Code = 5
	NotEnoughReplicas       Code = 6
	RequestTimedOut         Code = 7
	CorruptMessage          Code = 8
	FencedLeaderEpoch       Code = 9
	StaleVersion            Code = 10
	TopicExists             Code = 11
	UnknownMember           Code = 12
	IllegalGeneration       Code = 13
	NotController           Code = 14
	BrokerUnavailable       Code = 15
	ShuttingDown            Code = 16
	InvalidTopic            Code = 17
)

var codeNames = map[Code]string{
	None: "NONE", Unknown: "UNKNOWN", InvalidRequest: "INVALID_REQUEST",
	UnknownTopicOrPartition: "UNKNOWN_TOPIC_OR_PARTITION", NotLeader: "NOT_LEADER",
	OffsetOutOfRange: "OFFSET_OUT_OF_RANGE", NotEnoughReplicas: "NOT_ENOUGH_REPLICAS",
	RequestTimedOut: "REQUEST_TIMED_OUT", CorruptMessage: "CORRUPT_MESSAGE",
	FencedLeaderEpoch: "FENCED_LEADER_EPOCH", StaleVersion: "STALE_VERSION",
	TopicExists: "TOPIC_EXISTS", UnknownMember: "UNKNOWN_MEMBER",
	IllegalGeneration: "ILLEGAL_GENERATION", NotController: "NOT_CONTROLLER",
	BrokerUnavailable: "BROKER_UNAVAILABLE", ShuttingDown: "SHUTTING_DOWN",
	InvalidTopic: "INVALID_TOPIC",
}

func (c Code) Error() string {
	if n, ok := codeNames[c]; ok {
		return n
	}
	return fmt.Sprintf("ERROR_%d", int16(c))
}

// Err returns nil for None and the code otherwise.
func (c Code) Err() error {
	if c == None {
		return nil
	}
	return c
}

// Retriable reports whether a client should refresh metadata and retry.
func (c Code) Retriable() bool {
	switch c {
	case NotLeader, FencedLeaderEpoch, NotEnoughReplicas, RequestTimedOut,
		BrokerUnavailable, ShuttingDown, UnknownTopicOrPartition:
		return true
	}
	return false
}

// ---- produce / fetch ----

// ProduceRequest appends one record batch to one partition.
type ProduceRequest struct {
	Topic     string
	Partition int32
	Acks      int8 // 0, 1 or -1 (all)
	TimeoutMs int32
	Records   []byte // exactly one record batch
}

func (m *ProduceRequest) Encode(w *Writer) {
	w.Str(m.Topic)
	w.I32(m.Partition)
	w.I8(m.Acks)
	w.I32(m.TimeoutMs)
	w.Raw(m.Records)
}

func (m *ProduceRequest) Decode(r *Reader) {
	m.Topic, m.Partition, m.Acks, m.TimeoutMs, m.Records = r.Str(), r.I32(), r.I8(), r.I32(), r.Raw()
}

// ProduceResponse reports where the batch was written.
type ProduceResponse struct {
	Err        Code
	BaseOffset int64
}

func (m *ProduceResponse) Encode(w *Writer) { w.I16(int16(m.Err)); w.I64(m.BaseOffset) }
func (m *ProduceResponse) Decode(r *Reader) { m.Err, m.BaseOffset = Code(r.I16()), r.I64() }

// FetchRequest reads from one partition. ReplicaID is -1 for consumers and the
// follower's broker id for replication fetches.
type FetchRequest struct {
	ReplicaID   int32
	LeaderEpoch int32 // the epoch the fetcher believes is current, -1 to skip the check
	Topic       string
	Partition   int32
	Offset      int64
	MaxBytes    int32
	MaxWaitMs   int32
}

func (m *FetchRequest) Encode(w *Writer) {
	w.I32(m.ReplicaID)
	w.I32(m.LeaderEpoch)
	w.Str(m.Topic)
	w.I32(m.Partition)
	w.I64(m.Offset)
	w.I32(m.MaxBytes)
	w.I32(m.MaxWaitMs)
}

func (m *FetchRequest) Decode(r *Reader) {
	m.ReplicaID, m.LeaderEpoch, m.Topic, m.Partition = r.I32(), r.I32(), r.Str(), r.I32()
	m.Offset, m.MaxBytes, m.MaxWaitMs = r.I64(), r.I32(), r.I32()
}

// FetchResponse carries zero or more whole record batches.
type FetchResponse struct {
	Err            Code
	HighWatermark  int64
	LogStartOffset int64
	Records        []byte
}

func (m *FetchResponse) Encode(w *Writer) {
	w.I16(int16(m.Err))
	w.I64(m.HighWatermark)
	w.I64(m.LogStartOffset)
	w.Raw(m.Records)
}

func (m *FetchResponse) Decode(r *Reader) {
	m.Err, m.HighWatermark, m.LogStartOffset, m.Records = Code(r.I16()), r.I64(), r.I64(), r.Raw()
}

// ListOffsetsRequest asks the leader for a partition's offset range.
type ListOffsetsRequest struct {
	Topic     string
	Partition int32
}

func (m *ListOffsetsRequest) Encode(w *Writer) { w.Str(m.Topic); w.I32(m.Partition) }
func (m *ListOffsetsRequest) Decode(r *Reader) { m.Topic, m.Partition = r.Str(), r.I32() }

// ListOffsetsResponse returns the log start offset and the high watermark.
type ListOffsetsResponse struct {
	Err           Code
	StartOffset   int64
	HighWatermark int64
}

func (m *ListOffsetsResponse) Encode(w *Writer) {
	w.I16(int16(m.Err))
	w.I64(m.StartOffset)
	w.I64(m.HighWatermark)
}

func (m *ListOffsetsResponse) Decode(r *Reader) {
	m.Err, m.StartOffset, m.HighWatermark = Code(r.I16()), r.I64(), r.I64()
}

// OffsetsForLeaderEpochRequest is sent by a follower to find where its log
// diverges from the leader's.
type OffsetsForLeaderEpochRequest struct {
	Topic     string
	Partition int32
	Epoch     int32
}

func (m *OffsetsForLeaderEpochRequest) Encode(w *Writer) {
	w.Str(m.Topic)
	w.I32(m.Partition)
	w.I32(m.Epoch)
}

func (m *OffsetsForLeaderEpochRequest) Decode(r *Reader) {
	m.Topic, m.Partition, m.Epoch = r.Str(), r.I32(), r.I32()
}

// OffsetsForLeaderEpochResponse returns the largest epoch <= the requested one
// that the leader knows and the end offset of that epoch in the leader's log.
type OffsetsForLeaderEpochResponse struct {
	Err       Code
	Epoch     int32
	EndOffset int64
}

func (m *OffsetsForLeaderEpochResponse) Encode(w *Writer) {
	w.I16(int16(m.Err))
	w.I32(m.Epoch)
	w.I64(m.EndOffset)
}

func (m *OffsetsForLeaderEpochResponse) Decode(r *Reader) {
	m.Err, m.Epoch, m.EndOffset = Code(r.I16()), r.I32(), r.I64()
}

// ---- metadata ----

// PartitionState is the controller's view of one partition.
type PartitionState struct {
	Partition   int32
	Leader      int32 // -1 if offline
	LeaderEpoch int32
	Version     int32 // bumped on every change (leader or ISR)
	Replicas    []int32
	ISR         []int32
}

func (p *PartitionState) Encode(w *Writer) {
	w.I32(p.Partition)
	w.I32(p.Leader)
	w.I32(p.LeaderEpoch)
	w.I32(p.Version)
	w.I32s(p.Replicas)
	w.I32s(p.ISR)
}

func (p *PartitionState) Decode(r *Reader) {
	p.Partition, p.Leader, p.LeaderEpoch, p.Version = r.I32(), r.I32(), r.I32(), r.I32()
	p.Replicas, p.ISR = r.I32s(), r.I32s()
}

// Clone returns a deep copy.
func (p PartitionState) Clone() PartitionState {
	p.Replicas = append([]int32(nil), p.Replicas...)
	p.ISR = append([]int32(nil), p.ISR...)
	return p
}

// TopicMetadata lists a topic's partitions.
type TopicMetadata struct {
	Name       string
	Partitions []PartitionState
}

// BrokerInfo is a live broker's id and address.
type BrokerInfo struct {
	ID   int32
	Addr string
}

// Metadata is the cluster view served to clients and pushed to brokers.
type Metadata struct {
	Err            Code
	Version        int64
	ControllerAddr string
	Brokers        []BrokerInfo
	Topics         []TopicMetadata
}

func (m *Metadata) Encode(w *Writer) {
	w.I16(int16(m.Err))
	w.I64(m.Version)
	w.Str(m.ControllerAddr)
	w.I32(int32(len(m.Brokers)))
	for _, b := range m.Brokers {
		w.I32(b.ID)
		w.Str(b.Addr)
	}
	w.I32(int32(len(m.Topics)))
	for i := range m.Topics {
		t := &m.Topics[i]
		w.Str(t.Name)
		w.I32(int32(len(t.Partitions)))
		for j := range t.Partitions {
			t.Partitions[j].Encode(w)
		}
	}
}

func (m *Metadata) Decode(r *Reader) {
	m.Err, m.Version, m.ControllerAddr = Code(r.I16()), r.I64(), r.Str()
	m.Brokers = make([]BrokerInfo, r.count(6))
	for i := range m.Brokers {
		m.Brokers[i] = BrokerInfo{ID: r.I32(), Addr: r.Str()}
	}
	m.Topics = make([]TopicMetadata, r.count(6))
	for i := range m.Topics {
		m.Topics[i].Name = r.Str()
		m.Topics[i].Partitions = make([]PartitionState, r.count(24))
		for j := range m.Topics[i].Partitions {
			m.Topics[i].Partitions[j].Decode(r)
		}
	}
}

// Topic returns the metadata for name, or nil.
func (m *Metadata) Topic(name string) *TopicMetadata {
	for i := range m.Topics {
		if m.Topics[i].Name == name {
			return &m.Topics[i]
		}
	}
	return nil
}

// BrokerAddr returns the address of broker id, or "".
func (m *Metadata) BrokerAddr(id int32) string {
	for _, b := range m.Brokers {
		if b.ID == id {
			return b.Addr
		}
	}
	return ""
}

// MetadataRequest has no fields.
type MetadataRequest struct{}

func (m *MetadataRequest) Encode(w *Writer) {}
func (m *MetadataRequest) Decode(r *Reader) {}

// ---- controller APIs ----

// CreateTopicRequest creates a topic.
type CreateTopicRequest struct {
	Name              string
	Partitions        int32
	ReplicationFactor int32
}

func (m *CreateTopicRequest) Encode(w *Writer) {
	w.Str(m.Name)
	w.I32(m.Partitions)
	w.I32(m.ReplicationFactor)
}

func (m *CreateTopicRequest) Decode(r *Reader) {
	m.Name, m.Partitions, m.ReplicationFactor = r.Str(), r.I32(), r.I32()
}

// ErrorResponse is a response that carries only an error code and message.
type ErrorResponse struct {
	Err     Code
	Message string
}

func (m *ErrorResponse) Encode(w *Writer) { w.I16(int16(m.Err)); w.Str(m.Message) }
func (m *ErrorResponse) Decode(r *Reader) { m.Err, m.Message = Code(r.I16()), r.Str() }

// BrokerHeartbeatRequest registers a broker and keeps its session alive.
type BrokerHeartbeatRequest struct {
	BrokerID int32
	Addr     string
}

func (m *BrokerHeartbeatRequest) Encode(w *Writer) { w.I32(m.BrokerID); w.Str(m.Addr) }
func (m *BrokerHeartbeatRequest) Decode(r *Reader) { m.BrokerID, m.Addr = r.I32(), r.Str() }

// AlterISRRequest is sent by a partition leader to change the ISR.
type AlterISRRequest struct {
	BrokerID    int32
	Topic       string
	Partition   int32
	LeaderEpoch int32
	Version     int32
	ISR         []int32
}

func (m *AlterISRRequest) Encode(w *Writer) {
	w.I32(m.BrokerID)
	w.Str(m.Topic)
	w.I32(m.Partition)
	w.I32(m.LeaderEpoch)
	w.I32(m.Version)
	w.I32s(m.ISR)
}

func (m *AlterISRRequest) Decode(r *Reader) {
	m.BrokerID, m.Topic, m.Partition, m.LeaderEpoch, m.Version = r.I32(), r.Str(), r.I32(), r.I32(), r.I32()
	m.ISR = r.I32s()
}

// AlterISRResponse returns the partition state after the change.
type AlterISRResponse struct {
	Err   Code
	State PartitionState
}

func (m *AlterISRResponse) Encode(w *Writer) { w.I16(int16(m.Err)); m.State.Encode(w) }
func (m *AlterISRResponse) Decode(r *Reader) { m.Err = Code(r.I16()); m.State.Decode(r) }

// ---- consumer groups ----

// TopicPartition names one partition.
type TopicPartition struct {
	Topic     string
	Partition int32
}

func (tp TopicPartition) String() string { return fmt.Sprintf("%s-%d", tp.Topic, tp.Partition) }

func writeTPs(w *Writer, tps []TopicPartition) {
	w.I32(int32(len(tps)))
	for _, tp := range tps {
		w.Str(tp.Topic)
		w.I32(tp.Partition)
	}
}

func readTPs(r *Reader) []TopicPartition {
	out := make([]TopicPartition, r.count(6))
	for i := range out {
		out[i] = TopicPartition{Topic: r.Str(), Partition: r.I32()}
	}
	return out
}

// JoinGroupRequest adds (or re-adds) a member to a group. An empty MemberID
// asks the coordinator to assign one.
type JoinGroupRequest struct {
	Group            string
	MemberID         string
	Topics           []string
	SessionTimeoutMs int32
	Strategy         string // "range" or "roundrobin"
}

func (m *JoinGroupRequest) Encode(w *Writer) {
	w.Str(m.Group)
	w.Str(m.MemberID)
	w.Strs(m.Topics)
	w.I32(m.SessionTimeoutMs)
	w.Str(m.Strategy)
}

func (m *JoinGroupRequest) Decode(r *Reader) {
	m.Group, m.MemberID, m.Topics, m.SessionTimeoutMs, m.Strategy = r.Str(), r.Str(), r.Strs(), r.I32(), r.Str()
}

// GroupStateResponse is returned by JoinGroup and Heartbeat: the member's id,
// the current generation and the partitions assigned to the member in it.
type GroupStateResponse struct {
	Err        Code
	MemberID   string
	Generation int32
	Assignment []TopicPartition
}

func (m *GroupStateResponse) Encode(w *Writer) {
	w.I16(int16(m.Err))
	w.Str(m.MemberID)
	w.I32(m.Generation)
	writeTPs(w, m.Assignment)
}

func (m *GroupStateResponse) Decode(r *Reader) {
	m.Err, m.MemberID, m.Generation = Code(r.I16()), r.Str(), r.I32()
	m.Assignment = readTPs(r)
}

// GroupMemberRequest identifies a member (Heartbeat, LeaveGroup).
type GroupMemberRequest struct {
	Group    string
	MemberID string
}

func (m *GroupMemberRequest) Encode(w *Writer) { w.Str(m.Group); w.Str(m.MemberID) }
func (m *GroupMemberRequest) Decode(r *Reader) { m.Group, m.MemberID = r.Str(), r.Str() }

// PartitionOffset is a committed offset.
type PartitionOffset struct {
	TopicPartition
	Offset int64
}

// OffsetCommitRequest commits offsets for partitions the member owns in Generation.
type OffsetCommitRequest struct {
	Group      string
	MemberID   string
	Generation int32
	Offsets    []PartitionOffset
}

func (m *OffsetCommitRequest) Encode(w *Writer) {
	w.Str(m.Group)
	w.Str(m.MemberID)
	w.I32(m.Generation)
	w.I32(int32(len(m.Offsets)))
	for _, o := range m.Offsets {
		w.Str(o.Topic)
		w.I32(o.Partition)
		w.I64(o.Offset)
	}
}

func (m *OffsetCommitRequest) Decode(r *Reader) {
	m.Group, m.MemberID, m.Generation = r.Str(), r.Str(), r.I32()
	m.Offsets = make([]PartitionOffset, r.count(14))
	for i := range m.Offsets {
		m.Offsets[i] = PartitionOffset{TopicPartition{r.Str(), r.I32()}, r.I64()}
	}
}

// OffsetFetchRequest reads committed offsets.
type OffsetFetchRequest struct {
	Group      string
	Partitions []TopicPartition
}

func (m *OffsetFetchRequest) Encode(w *Writer) { w.Str(m.Group); writeTPs(w, m.Partitions) }
func (m *OffsetFetchRequest) Decode(r *Reader) { m.Group = r.Str(); m.Partitions = readTPs(r) }

// OffsetFetchResponse returns committed offsets (-1 if none).
type OffsetFetchResponse struct {
	Err     Code
	Offsets []PartitionOffset
}

func (m *OffsetFetchResponse) Encode(w *Writer) {
	w.I16(int16(m.Err))
	w.I32(int32(len(m.Offsets)))
	for _, o := range m.Offsets {
		w.Str(o.Topic)
		w.I32(o.Partition)
		w.I64(o.Offset)
	}
}

func (m *OffsetFetchResponse) Decode(r *Reader) {
	m.Err = Code(r.I16())
	m.Offsets = make([]PartitionOffset, r.count(14))
	for i := range m.Offsets {
		m.Offsets[i] = PartitionOffset{TopicPartition{r.Str(), r.I32()}, r.I64()}
	}
}
