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

export type { TcpTransportOptions, Transport } from "./transport.js";
export { connectTcp, TcpTransport } from "./transport.js";

export type { ClientOptions, PublishInput, PublishResult, TopicSpec } from "./client.js";
export { Client } from "./client.js";

export type {
  CreateTopicRequest,
  FetchRequest,
  Frame,
  HandshakeRequest,
  HandshakeResponse,
  HighWaterRequest,
  HighWaterResponse,
  MetadataRequest,
  MetadataResponse,
  ProduceRequest,
  ProduceResponse,
  WireHeader,
  WireRecord,
} from "./wire.js";
export {
  Codec,
  CredentialKind,
  decodeCreateTopicRequest,
  decodeFetchRequest,
  decodeFrame,
  decodeHandshakeRequest,
  decodeHandshakeResponse,
  decodeHighWaterRequest,
  decodeHighWaterResponse,
  decodeMetadataRequest,
  decodeMetadataResponse,
  decodeProduceRequest,
  decodeProduceResponse,
  decodeWireRecord,
  encodeCreateTopicRequest,
  encodeFetchRequest,
  encodeFrame,
  encodeHandshakeRequest,
  encodeHandshakeResponse,
  encodeHighWaterRequest,
  encodeHighWaterResponse,
  encodeMetadataRequest,
  encodeMetadataResponse,
  encodeProduceRequest,
  encodeProduceResponse,
  encodeWireRecord,
  MAX_FRAME_BYTES,
  OpCode,
  readStatus,
  Status,
  WIRE_VERSION,
} from "./wire.js";
