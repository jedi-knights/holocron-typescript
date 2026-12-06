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

export type {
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
