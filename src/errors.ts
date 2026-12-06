/**
 * Typed error hierarchy. Mirrors the Python SDK's `holocron.errors`
 * module and the broker's `proto.Status` enum. A caller should
 * `instanceof`-check against the specific subclass they care about;
 * callers that just want "something went wrong on the broker side"
 * can check against `HolocronError`.
 */

export class HolocronError extends Error {
  override readonly name: string = "HolocronError";
  constructor(message: string) {
    super(message);
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

/** The broker rejected the frame as malformed or unsupported. */
export class ProtocolError extends HolocronError {
  override readonly name = "ProtocolError";
}

/** The topic name does not exist in the broker's metadata. */
export class UnknownTopicError extends HolocronError {
  override readonly name = "UnknownTopicError";
}

/** The partition index is out of range for the topic. */
export class InvalidPartitionError extends HolocronError {
  override readonly name = "InvalidPartitionError";
}

/** The request payload failed semantic validation. */
export class InvalidRequestError extends HolocronError {
  override readonly name = "InvalidRequestError";
}

/** A topic with the requested name already exists. */
export class TopicExistsError extends HolocronError {
  override readonly name = "TopicExistsError";
}

/** The client and broker disagree on wire version. */
export class VersionMismatchError extends HolocronError {
  override readonly name = "VersionMismatchError";
}

/** The consumer group does not recognise this member ID. */
export class UnknownMemberError extends HolocronError {
  override readonly name = "UnknownMemberError";
}

/** A group rebalance is required before this request can proceed. */
export class RebalanceNeededError extends HolocronError {
  override readonly name = "RebalanceNeededError";
}

/** This broker is not the leader for the requested partition. */
export class NotLeaderError extends HolocronError {
  override readonly name = "NotLeaderError";
}

/** The request lacked valid authentication. */
export class UnauthorizedError extends HolocronError {
  override readonly name = "UnauthorizedError";
}

/** The authenticated principal does not have permission for this operation. */
export class ForbiddenError extends HolocronError {
  override readonly name = "ForbiddenError";
}

/** The broker rate-limited this request. */
export class RateLimitedError extends HolocronError {
  override readonly name = "RateLimitedError";
}

/** The broker encountered an internal error servicing the request. */
export class InternalError extends HolocronError {
  override readonly name = "InternalError";
}
