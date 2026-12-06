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
  Frame,
  HandshakeRequest,
  HandshakeResponse,
  ProduceRequest,
  ProduceResponse,
  WireHeader,
  WireRecord,
} from "./wire.js";
export {
  CredentialKind,
  decodeFrame,
  decodeHandshakeRequest,
  decodeHandshakeResponse,
  decodeProduceRequest,
  decodeProduceResponse,
  decodeWireRecord,
  encodeFrame,
  encodeHandshakeRequest,
  encodeHandshakeResponse,
  encodeProduceRequest,
  encodeProduceResponse,
  encodeWireRecord,
  MAX_FRAME_BYTES,
  OpCode,
  readStatus,
  Status,
  WIRE_VERSION,
} from "./wire.js";
