/**
 * `ConsumerGroupSession` — stateful wrapper over the three wire-
 * level consumer-group opcodes (`joinGroup`, `heartbeat`,
 * `leaveGroup`) exposed on `Client`. Owns the group identity
 * (memberID + generation) and a background heartbeat loop so
 * callers only think about assignments and offsets.
 *
 * Shape:
 *
 *     const session = await ConsumerGroupSession.start(client, {
 *       group: "analytics",
 *       topics: ["events"],
 *     });
 *     session.onRebalance((assignments) => { // react to new assignments
 *     });
 *     // ... call client.fetch(topic, partition, { fromOffset }) against
 *     // session.assignments and session.commit(topic, partition, offset) ...
 *     await session.close();  // leaveGroup + stop heartbeat
 *
 * Fetching is NOT driven by the session today — callers run their
 * own `fetch` / `subscribe` loop against `session.assignments`.
 * A future slice adds a one-shot `.consume({ handler })` facade on
 * top of the session.
 */

import type { Client } from "./client.js";
import type { AssignmentEntry, Codec, WireRecord } from "./wire.js";

/** Options for `ConsumerGroupSession.start`. */
export interface ConsumerGroupSessionOptions {
  readonly group: string;
  readonly topics: readonly string[];
  /**
   * Long-poll heartbeat wait budget, in milliseconds. Larger
   * values reduce broker round-trips at the cost of slower
   * rebalance pickup. Default 30_000 (30s). Rebalances still
   * propagate within this budget because the broker returns
   * early when it has something to say.
   */
  readonly heartbeatMaxWaitMs?: number;
  /**
   * How long the session waits between successful heartbeat
   * completions before issuing the next one. Default 0 — fire
   * the next heartbeat immediately on return, so a
   * `heartbeatMaxWaitMs=30000` session issues one heartbeat
   * roughly every 30 s. Set a positive value to add artificial
   * spacing (e.g. for tests or very low-traffic brokers).
   */
  readonly heartbeatIntervalMs?: number;
}

/** Callback type for rebalance notifications. */
export type RebalanceHandler = (assignments: readonly AssignmentEntry[]) => void;

/** Context passed to the consume handler alongside each record. */
export interface ConsumeContext {
  readonly topic: string;
  readonly partition: number;
}

/**
 * The per-record callback invoked by `session.consume`. The record
 * is committed after the handler resolves successfully. A thrown
 * exception (or rejected promise) stops the consume loop and
 * propagates the error to `consume`'s returned promise — the record
 * is NOT committed in that case, so the next consume on the same
 * group will retry it.
 */
export type ConsumeHandler = (record: WireRecord, ctx: ConsumeContext) => void | Promise<void>;

/** Options for `session.consume`. */
export interface ConsumeOptions {
  readonly handler: ConsumeHandler;
  /** Records per inner fetch call. Default 32. */
  readonly batchSize?: number;
  /** Long-poll wait budget per fetch, in ms. Default 500. */
  readonly maxWaitMs?: number;
  /**
   * Stop when every partition reports an empty fetch in the same
   * pass. Useful for drain-and-exit workloads (ETL batch, tests).
   * Default `false` — the loop long-polls indefinitely until the
   * signal aborts.
   */
  readonly stopAtHighWater?: boolean;
  /**
   * Abort the loop cleanly. Any in-flight fetch finishes; the
   * handler for the record it returned is skipped if the signal
   * is already aborted by then.
   */
  readonly signal?: AbortSignal;
  /**
   * Codec the client is willing to accept on each fetch. Default
   * `Codec.None`. Pass `Codec.LZ4` to let the broker LZ4-compress
   * the response body — the SDK transparently decompresses before
   * invoking the handler.
   */
  readonly acceptCodec?: Codec;
}

/**
 * A live consumer-group session. Construct via the static
 * `start` factory, not `new` — the factory runs the handshake
 * `joinGroup` call before returning so the session already has
 * assignments on its first observable instant.
 */
export class ConsumerGroupSession {
  readonly group: string;
  readonly memberID: string;
  private currentGeneration: number;
  private currentAssignments: readonly AssignmentEntry[];
  private readonly rebalanceCallbacks: RebalanceHandler[] = [];
  private heartbeatRunning = false;
  private closed = false;

  private constructor(
    private readonly client: Client,
    private readonly opts: Required<
      Pick<ConsumerGroupSessionOptions, "heartbeatMaxWaitMs" | "heartbeatIntervalMs">
    > &
      ConsumerGroupSessionOptions,
    initial: { memberID: string; generation: number; assignments: readonly AssignmentEntry[] },
  ) {
    this.group = opts.group;
    this.memberID = initial.memberID;
    this.currentGeneration = initial.generation;
    this.currentAssignments = initial.assignments;
  }

  /**
   * Join the group and return a ready session. Starts the
   * background heartbeat loop before returning.
   */
  static async start(
    client: Client,
    opts: ConsumerGroupSessionOptions,
  ): Promise<ConsumerGroupSession> {
    const resolved = {
      ...opts,
      heartbeatMaxWaitMs: opts.heartbeatMaxWaitMs ?? 30_000,
      heartbeatIntervalMs: opts.heartbeatIntervalMs ?? 0,
    };
    const joined = await client.joinGroup({
      group: opts.group,
      topics: opts.topics,
    });
    const session = new ConsumerGroupSession(client, resolved, {
      memberID: joined.memberID,
      generation: joined.generation,
      assignments: joined.assignments,
    });
    session.spawnHeartbeatLoop();
    return session;
  }

  /** Current partition assignments. Mutates on rebalance. */
  get assignments(): readonly AssignmentEntry[] {
    return this.currentAssignments;
  }

  /** Current generation. Bumps on every rebalance-triggered rejoin. */
  get generation(): number {
    return this.currentGeneration;
  }

  /**
   * Register a callback invoked after every rebalance. The
   * callback receives the fresh assignment list; the session's
   * `.assignments` getter is also updated by the time the
   * callback fires, so either source works. Fired once per
   * rebalance; multiple callbacks run in registration order.
   */
  onRebalance(cb: RebalanceHandler): void {
    this.rebalanceCallbacks.push(cb);
  }

  /**
   * Commit an offset under this session's group. Equivalent to
   * calling `client.commit({ group, topic, partition, offset })`
   * directly — exposed on the session so callers don't repeat
   * the group name on every commit.
   */
  async commit(topic: string, partition: number, offset: bigint): Promise<void> {
    await this.client.commit({ group: this.group, topic, partition, offset });
  }

  /**
   * Fetch, invoke the handler, and commit — one record at a time,
   * sequentially across the current `assignments`. Records inside
   * one partition are strictly ordered; partitions interleave per
   * round-robin pass.
   *
   * The commit happens AFTER the handler resolves, so a handler
   * throw rolls the record back (the next consume call on the same
   * group will retry it). Rebalances are honoured between passes:
   * if `.assignments` changes under us, the next round-robin pass
   * sees the new list.
   *
   * Set `stopAtHighWater: true` for drain-and-exit workloads
   * (ETL batch, tests); otherwise the loop long-polls indefinitely
   * until the `signal` aborts.
   *
   * Starting position per partition: the `committedOffset + 1` from
   * the current assignment, or 0 when `committedOffset === -1n`
   * (never committed under this group).
   */
  async consume(opts: ConsumeOptions): Promise<void> {
    const batchSize = opts.batchSize ?? 32;
    const maxWaitMs = opts.maxWaitMs ?? 500;
    /** Per-partition cursor. Key: `topic#partition`. */
    const cursors = new Map<string, bigint>();
    /** Seed a cursor for an assignment the loop hasn't seen yet. */
    const seed = (a: AssignmentEntry): bigint => {
      const key = `${a.topic}#${a.partition}`;
      const existing = cursors.get(key);
      if (existing !== undefined) {
        return existing;
      }
      const start = a.committedOffset === -1n ? 0n : a.committedOffset + 1n;
      cursors.set(key, start);
      return start;
    };

    while (!this.closed && !(opts.signal?.aborted ?? false)) {
      const snapshot = this.currentAssignments;
      let sawAnyRecord = false;
      for (const a of snapshot) {
        if (opts.signal?.aborted ?? false) {
          return;
        }
        const fromOffset = seed(a);
        const result = await this.client.fetch(a.topic, a.partition, {
          fromOffset,
          maxRecords: batchSize,
          maxWaitMs,
          ...(opts.acceptCodec !== undefined ? { acceptCodec: opts.acceptCodec } : {}),
        });
        if (result.records.length === 0) {
          continue;
        }
        sawAnyRecord = true;
        for (const rec of result.records) {
          if (opts.signal?.aborted ?? false) {
            return;
          }
          await opts.handler(rec, { topic: a.topic, partition: a.partition });
          // Handler succeeded — commit and advance.
          await this.commit(a.topic, a.partition, rec.offset);
          cursors.set(`${a.topic}#${a.partition}`, rec.offset + 1n);
        }
      }
      if (!sawAnyRecord && opts.stopAtHighWater === true) {
        return;
      }
    }
  }

  /**
   * Leave the group and stop the heartbeat loop. Idempotent.
   * Pending heartbeats return harmlessly after the leave call —
   * the broker already removed this member so a stale
   * HeartbeatResponse only indicates `rebalanceNeeded`, which
   * this session ignores once closed.
   */
  async close(): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    try {
      await this.client.leaveGroup({ group: this.group, memberID: this.memberID });
    } catch {
      // Leave is best-effort — if the socket is already dead,
      // the broker's session-expiry sweeper reclaims the slot.
    }
  }

  // --------------------------------------------------------------------------
  // Internal
  // --------------------------------------------------------------------------

  private spawnHeartbeatLoop(): void {
    if (this.heartbeatRunning) {
      return;
    }
    this.heartbeatRunning = true;
    void this.runHeartbeatLoop();
  }

  private async runHeartbeatLoop(): Promise<void> {
    while (!this.closed) {
      let rebalanceNeeded = false;
      try {
        const hb = await this.client.heartbeat({
          group: this.group,
          memberID: this.memberID,
          generation: this.currentGeneration,
          maxWaitMs: this.opts.heartbeatMaxWaitMs,
        });
        rebalanceNeeded = hb.rebalanceNeeded;
      } catch {
        // Broker rejected the heartbeat (session gone, transport
        // dead, etc). Surface via the next operation; the loop
        // bails here rather than busy-spinning.
        this.heartbeatRunning = false;
        return;
      }
      if (this.closed) {
        return;
      }
      if (rebalanceNeeded) {
        await this.rejoin();
      }
      if (this.opts.heartbeatIntervalMs > 0) {
        await new Promise<void>((resolve) => setTimeout(resolve, this.opts.heartbeatIntervalMs));
      }
    }
    this.heartbeatRunning = false;
  }

  private async rejoin(): Promise<void> {
    try {
      const joined = await this.client.joinGroup({
        group: this.group,
        memberID: this.memberID,
        topics: this.opts.topics,
      });
      this.currentGeneration = joined.generation;
      this.currentAssignments = joined.assignments;
      for (const cb of this.rebalanceCallbacks) {
        try {
          cb(this.currentAssignments);
        } catch {
          // Callbacks are user code; don't let one bad one stop
          // the loop or downstream callbacks.
        }
      }
    } catch {
      // Rejoin failed (transport dead, broker down). The loop
      // will try again after the next heartbeat returns a
      // rebalance signal, OR the session surfaces the error via
      // client.commit / client.fetch failing.
    }
  }
}
