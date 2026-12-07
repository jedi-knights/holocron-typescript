/**
 * Public surface of the Holocron TypeScript SDK. Keep this file
 * thin — re-exports only. Helpers grow in their own modules.
 */

export {
  ForbiddenError,
  HolocronError,
  InternalError,
  InvalidPartitionError,
  InvalidRequestError,
  NotLeaderError,
  ProtocolError,
  RateLimitedError,
  RebalanceNeededError,
  TopicExistsError,
  UnauthorizedError,
  UnknownMemberError,
  UnknownTopicError,
  VersionMismatchError,
} from "./errors.js";

export type { Header, PartitionRef, Record } from "./record.js";
export { makeRecord } from "./record.js";

export type { Partitioner } from "./partitioner.js";
export { DefaultPartitioner, fnv1a32 } from "./partitioner.js";

export {
  HeaderProducerID,
  HeaderProducerSeq,
  encodeSeq as encodeIdempotencySeq,
  newProducerID,
  stampIdempotencyHeaders,
} from "./idempotency.js";

export type { TcpTransportOptions, TlsTransportOptions, Transport } from "./transport.js";
export { connectTcp, connectTls, TcpTransport } from "./transport.js";

export type {
  ClientOptions,
  FetchOptions,
  FetchResult,
  PublishBatchResult,
  PublishInput,
  PublishResult,
  SubscribeOptions,
  TopicSpec,
} from "./client.js";
export { Client } from "./client.js";

export type {
  ConsumeContext,
  ConsumeHandler,
  ConsumeOptions,
  ConsumerGroupSessionOptions,
  RebalanceHandler,
} from "./consumer-group.js";
export { ConsumerGroupSession } from "./consumer-group.js";

export type {
  AssignmentEntry,
  CommitRequest,
  CreateTopicRequest,
  DeleteGroupRequest,
  DeleteTopicRequest,
  DescribeGroupRequest,
  DescribeGroupResponse,
  FetchRequest,
  FetchResponse,
  Frame,
  GroupSummary,
  HandshakeRequest,
  HandshakeResponse,
  HeartbeatRequest,
  HeartbeatResponse,
  HighWaterRequest,
  HighWaterResponse,
  JoinGroupRequest,
  JoinGroupResponse,
  LeaveGroupRequest,
  ListGroupsRequest,
  ListGroupsResponse,
  ListTopicsRequest,
  ListTopicsResponse,
  MemberAssignment,
  MetadataRequest,
  MetadataResponse,
  ProduceBatchRequest,
  ProduceBatchResponse,
  ProduceRequest,
  ProduceResponse,
  TopicConfig,
  WireHeader,
  WireRecord,
} from "./wire.js";
export {
  Codec,
  CredentialKind,
  decodeCommitRequest,
  decodeCreateTopicRequest,
  decodeDeleteGroupRequest,
  decodeDeleteTopicRequest,
  decodeDescribeGroupRequest,
  decodeDescribeGroupResponse,
  decodeFetchRequest,
  decodeFetchResponse,
  decodeFrame,
  decodeFramedRecord,
  decodeHandshakeRequest,
  decodeHandshakeResponse,
  decodeHeartbeatRequest,
  decodeHeartbeatResponse,
  decodeHighWaterRequest,
  decodeHighWaterResponse,
  decodeJoinGroupRequest,
  decodeJoinGroupResponse,
  decodeLeaveGroupRequest,
  decodeListGroupsRequest,
  decodeListGroupsResponse,
  decodeListTopicsRequest,
  decodeListTopicsResponse,
  decodeMetadataRequest,
  decodeMetadataResponse,
  decodeProduceBatchRequest,
  decodeProduceBatchResponse,
  decodeProduceRequest,
  decodeProduceResponse,
  decodeWireRecord,
  encodeCommitRequest,
  encodeCreateTopicRequest,
  encodeDeleteGroupRequest,
  encodeDeleteTopicRequest,
  encodeDescribeGroupRequest,
  encodeDescribeGroupResponse,
  encodeFetchRequest,
  encodeFetchResponse,
  encodeFrame,
  encodeFramedRecord,
  encodeHandshakeRequest,
  encodeHandshakeResponse,
  encodeHeartbeatRequest,
  encodeHeartbeatResponse,
  encodeHighWaterRequest,
  encodeHighWaterResponse,
  encodeJoinGroupRequest,
  encodeJoinGroupResponse,
  encodeLeaveGroupRequest,
  encodeListGroupsRequest,
  encodeListGroupsResponse,
  encodeListTopicsRequest,
  encodeListTopicsResponse,
  encodeMetadataRequest,
  encodeMetadataResponse,
  encodeProduceBatchRequest,
  encodeProduceBatchResponse,
  encodeProduceRequest,
  encodeProduceResponse,
  encodeWireRecord,
  MAX_FRAME_BYTES,
  NoOffset,
  OpCode,
  readStatus,
  Status,
  WIRE_VERSION,
} from "./wire.js";

export { crc32c } from "./crc32c.js";
