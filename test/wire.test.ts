/**
 * Byte-for-byte conformance against the main repo's wire v1
 * fixture file. Every encoder/decoder pair is pinned to the Go
 * reference output in `test/fixtures/wire-v1-fixtures.json`; any
 * drift in either direction surfaces here before shipping.
 *
 * The fixture file is produced by the Go wire-capture script
 * (`go run ./scripts/wire-capture --format=json` in the main
 * repo) and refreshed by `npm run fixtures:refresh`.
 *
 * HandshakeRequest + ProduceRequest + ProduceResponse are pinned
 * today. FetchRequest / FetchResponse / etc. land in follow-ups as
 * their encoders are implemented.
 */

import { describe, expect, it } from "vitest";
import {
  type Codec,
  type CredentialKind,
  WIRE_VERSION,
  decodeAddVoterRequest,
  decodeClusterMembersRequest,
  decodeClusterMembersResponse,
  decodeClusterStatusRequest,
  decodeClusterStatusResponse,
  decodeCommitRequest,
  decodeCreateTopicRequest,
  decodeDeleteGroupRequest,
  decodeDeleteTopicRequest,
  decodeDescribeGroupRequest,
  decodeDescribeGroupResponse,
  decodeFetchRequest,
  decodeFetchResponse,
  decodeFetchSegmentChunkRequest,
  decodeFetchSegmentChunkResponse,
  decodeHandshakeRequest,
  decodeHeartbeatRequest,
  decodeHeartbeatResponse,
  decodeHighWaterRequest,
  decodeHighWaterResponse,
  decodeJoinGroupRequest,
  decodeJoinGroupResponse,
  decodeLeaveGroupRequest,
  decodeListGroupOffsetsRequest,
  decodeListGroupOffsetsResponse,
  decodeListGroupsRequest,
  decodeListGroupsResponse,
  decodeListSegmentsRequest,
  decodeListSegmentsResponse,
  decodeListTopicsRequest,
  decodeListTopicsResponse,
  decodeMetadataRequest,
  decodeMetadataResponse,
  decodeProduceBatchRequest,
  decodeProduceBatchResponse,
  decodeProduceRequest,
  decodeProduceResponse,
  decodeRemoveVoterRequest,
  decodeUpdateTopicConfigRequest,
  encodeAddVoterRequest,
  encodeClusterMembersRequest,
  encodeClusterMembersResponse,
  encodeClusterStatusRequest,
  encodeClusterStatusResponse,
  encodeCommitRequest,
  encodeCreateTopicRequest,
  encodeDeleteGroupRequest,
  encodeDeleteTopicRequest,
  encodeDescribeGroupRequest,
  encodeDescribeGroupResponse,
  encodeFetchRequest,
  encodeFetchResponse,
  encodeFetchSegmentChunkRequest,
  encodeFetchSegmentChunkResponse,
  encodeHandshakeRequest,
  encodeHeartbeatRequest,
  encodeHeartbeatResponse,
  encodeHighWaterRequest,
  encodeHighWaterResponse,
  encodeJoinGroupRequest,
  encodeJoinGroupResponse,
  encodeLeaveGroupRequest,
  encodeListGroupOffsetsRequest,
  encodeListGroupOffsetsResponse,
  encodeListGroupsRequest,
  encodeListGroupsResponse,
  encodeListSegmentsRequest,
  encodeListSegmentsResponse,
  encodeListTopicsRequest,
  encodeListTopicsResponse,
  encodeMetadataRequest,
  encodeMetadataResponse,
  encodeProduceBatchRequest,
  encodeProduceBatchResponse,
  encodeProduceRequest,
  encodeProduceResponse,
  encodeRemoveVoterRequest,
  encodeUpdateTopicConfigRequest,
} from "../src/wire.js";
import fixtures from "./fixtures/wire-v1-fixtures.json" with { type: "json" };

interface Fixture {
  readonly name: string;
  readonly about: string;
  readonly struct: Record<string, unknown>;
  readonly hex: string;
}

interface FixtureFile {
  readonly stable_api_version: number;
  readonly wire_version: number;
  readonly entries: readonly Fixture[];
}

const fx = fixtures as FixtureFile;

/** Decode a hex string (no "0x" prefix, no separators) to bytes. */
function fromHex(h: string): Uint8Array {
  if (h.length % 2 !== 0) {
    throw new Error(`hex length ${h.length} is not even`);
  }
  const out = new Uint8Array(h.length / 2);
  for (let i = 0; i < out.length; i++) {
    const hi = Number.parseInt(h.slice(i * 2, i * 2 + 1), 16);
    const lo = Number.parseInt(h.slice(i * 2 + 1, i * 2 + 2), 16);
    if (Number.isNaN(hi) || Number.isNaN(lo)) {
      throw new Error(`invalid hex at offset ${i * 2}: ${h.slice(i * 2, i * 2 + 2)}`);
    }
    out[i] = (hi << 4) | lo;
  }
  return out;
}

function toHex(b: Uint8Array): string {
  return Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

function requireFixture(name: string): Fixture {
  const found = fx.entries.find((e) => e.name === name);
  if (!found) {
    throw new Error(`fixture ${name} not found`);
  }
  return found;
}

describe("fixture file sanity", () => {
  it("has entries", () => {
    expect(fx.entries.length).toBeGreaterThan(0);
  });

  it("advertises a wire_version the SDK understands", () => {
    // The SDK's WIRE_VERSION tracks the fixture file's version.
    // If this fails, refresh the fixtures and bump WIRE_VERSION.
    expect(fx.wire_version).toBe(WIRE_VERSION);
  });
});

describe("HandshakeRequest conformance", () => {
  const fixture = requireFixture("HandshakeRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const credential = base64Decode(fixture.struct.Credential_b64 as string);
    const got = encodeHandshakeRequest({
      version: fixture.struct.Version as number,
      kind: fixture.struct.CredentialKind as CredentialKind,
      credential,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeHandshakeRequest(wantBytes);
    expect(decoded.version).toBe(fixture.struct.Version);
    expect(decoded.kind).toBe(fixture.struct.CredentialKind);
    expect(toHex(decoded.credential)).toBe(
      toHex(base64Decode(fixture.struct.Credential_b64 as string)),
    );
  });
});

describe("ProduceRequest conformance", () => {
  const fixture = requireFixture("ProduceRequest");
  const wantBytes = fromHex(fixture.hex);
  const recStruct = fixture.struct.Record as {
    HeaderKeys: readonly string[];
    Key_b64: string;
    Offset: number;
    Timestamp: number;
    Value_b64: string;
  };

  it("encodes to the reference byte sequence", () => {
    const got = encodeProduceRequest({
      topic: fixture.struct.Topic as string,
      partition: fixture.struct.Partition as number,
      record: {
        offset: BigInt(recStruct.Offset),
        timestamp: BigInt(recStruct.Timestamp),
        key: base64Decode(recStruct.Key_b64),
        value: base64Decode(recStruct.Value_b64),
        headers: [],
      },
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeProduceRequest(wantBytes);
    expect(decoded.topic).toBe(fixture.struct.Topic);
    expect(decoded.partition).toBe(fixture.struct.Partition);
    expect(decoded.record.offset).toBe(BigInt(recStruct.Offset));
    expect(decoded.record.timestamp).toBe(BigInt(recStruct.Timestamp));
    expect(toHex(decoded.record.key)).toBe(toHex(base64Decode(recStruct.Key_b64)));
    expect(toHex(decoded.record.value)).toBe(toHex(base64Decode(recStruct.Value_b64)));
    expect(decoded.record.headers).toHaveLength(0);
  });
});

describe("ProduceResponse conformance", () => {
  const fixture = requireFixture("ProduceResponse");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeProduceResponse({ offset: BigInt(fixture.struct.Offset as number) });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeProduceResponse(wantBytes);
    expect(decoded.offset).toBe(BigInt(fixture.struct.Offset as number));
  });
});

describe("FetchRequest conformance", () => {
  const fixture = requireFixture("FetchRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeFetchRequest({
      topic: fixture.struct.Topic as string,
      partition: fixture.struct.Partition as number,
      fromOffset: BigInt(fixture.struct.FromOffset as number),
      maxRecords: fixture.struct.MaxRecords as number,
      maxWaitMs: fixture.struct.MaxWaitMs as number,
      acceptCodec: fixture.struct.AcceptCodec as Codec,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeFetchRequest(wantBytes);
    expect(decoded.topic).toBe(fixture.struct.Topic);
    expect(decoded.partition).toBe(fixture.struct.Partition);
    expect(decoded.fromOffset).toBe(BigInt(fixture.struct.FromOffset as number));
    expect(decoded.maxRecords).toBe(fixture.struct.MaxRecords);
    expect(decoded.maxWaitMs).toBe(fixture.struct.MaxWaitMs);
    expect(decoded.acceptCodec).toBe(fixture.struct.AcceptCodec);
  });
});

describe("MetadataRequest conformance", () => {
  const fixture = requireFixture("MetadataRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeMetadataRequest({ topic: fixture.struct.Topic as string });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeMetadataRequest(wantBytes);
    expect(decoded.topic).toBe(fixture.struct.Topic);
  });
});

describe("MetadataResponse conformance", () => {
  const fixture = requireFixture("MetadataResponse");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeMetadataResponse({
      partitionCount: fixture.struct.PartitionCount as number,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeMetadataResponse(wantBytes);
    expect(decoded.partitionCount).toBe(fixture.struct.PartitionCount);
  });
});

describe("HighWaterRequest conformance", () => {
  const fixture = requireFixture("HighWaterRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeHighWaterRequest({
      topic: fixture.struct.Topic as string,
      partition: fixture.struct.Partition as number,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeHighWaterRequest(wantBytes);
    expect(decoded.topic).toBe(fixture.struct.Topic);
    expect(decoded.partition).toBe(fixture.struct.Partition);
  });
});

describe("HighWaterResponse conformance", () => {
  const fixture = requireFixture("HighWaterResponse");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeHighWaterResponse({
      highWater: BigInt(fixture.struct.HighWater as number),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeHighWaterResponse(wantBytes);
    expect(decoded.highWater).toBe(BigInt(fixture.struct.HighWater as number));
  });
});

describe("CreateTopicRequest conformance", () => {
  const fixture = requireFixture("CreateTopicRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeCreateTopicRequest({
      name: fixture.struct.Name as string,
      partitionCount: fixture.struct.PartitionCount as number,
      retentionMs: BigInt(fixture.struct.RetentionMs as number),
      segmentBytes: BigInt(fixture.struct.SegmentBytes as number),
      compacted: fixture.struct.Compacted as boolean,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeCreateTopicRequest(wantBytes);
    expect(decoded.name).toBe(fixture.struct.Name);
    expect(decoded.partitionCount).toBe(fixture.struct.PartitionCount);
    expect(decoded.retentionMs).toBe(BigInt(fixture.struct.RetentionMs as number));
    expect(decoded.segmentBytes).toBe(BigInt(fixture.struct.SegmentBytes as number));
    expect(decoded.compacted).toBe(fixture.struct.Compacted);
  });
});

describe("DeleteTopicRequest conformance", () => {
  const fixture = requireFixture("DeleteTopicRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeDeleteTopicRequest({ name: fixture.struct.Name as string });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeDeleteTopicRequest(wantBytes);
    expect(decoded.name).toBe(fixture.struct.Name);
  });
});

describe("DeleteGroupRequest conformance", () => {
  const fixture = requireFixture("DeleteGroupRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeDeleteGroupRequest({ group: fixture.struct.Group as string });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeDeleteGroupRequest(wantBytes);
    expect(decoded.group).toBe(fixture.struct.Group);
  });
});

describe("UpdateTopicConfigRequest conformance", () => {
  const fixture = requireFixture("UpdateTopicConfigRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeUpdateTopicConfigRequest({
      name: fixture.struct.Name as string,
      retentionMs: BigInt(fixture.struct.RetentionMs as number),
      segmentBytes: BigInt(fixture.struct.SegmentBytes as number),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeUpdateTopicConfigRequest(wantBytes);
    expect(decoded.name).toBe(fixture.struct.Name);
    expect(decoded.retentionMs).toBe(BigInt(fixture.struct.RetentionMs as number));
    expect(decoded.segmentBytes).toBe(BigInt(fixture.struct.SegmentBytes as number));
  });
});

describe("ClusterStatusRequest conformance", () => {
  const fixture = requireFixture("ClusterStatusRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence (empty body)", () => {
    const got = encodeClusterStatusRequest();
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeClusterStatusRequest(wantBytes);
    expect(decoded).toEqual({});
  });
});

describe("ClusterStatusResponse conformance", () => {
  const fixture = requireFixture("ClusterStatusResponse");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeClusterStatusResponse({
      nodeID: fixture.struct.NodeID as string,
      isLeader: fixture.struct.IsLeader as boolean,
      leaderID: fixture.struct.LeaderID as string,
      leaderAddr: fixture.struct.LeaderAddr as string,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeClusterStatusResponse(wantBytes);
    expect(decoded.nodeID).toBe(fixture.struct.NodeID);
    expect(decoded.isLeader).toBe(fixture.struct.IsLeader);
    expect(decoded.leaderID).toBe(fixture.struct.LeaderID);
    expect(decoded.leaderAddr).toBe(fixture.struct.LeaderAddr);
  });
});

interface FixtureClusterMember {
  readonly ID: string;
  readonly Addr: string;
}

describe("ClusterMembersRequest conformance", () => {
  const fixture = requireFixture("ClusterMembersRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence (empty body)", () => {
    const got = encodeClusterMembersRequest();
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeClusterMembersRequest(wantBytes);
    expect(decoded).toEqual({});
  });
});

describe("ClusterMembersResponse conformance", () => {
  const fixture = requireFixture("ClusterMembersResponse");
  const wantBytes = fromHex(fixture.hex);
  const members = fixture.struct.Members as readonly FixtureClusterMember[];

  it("encodes to the reference byte sequence", () => {
    const got = encodeClusterMembersResponse({
      members: members.map((m) => ({ id: m.ID, addr: m.Addr })),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeClusterMembersResponse(wantBytes);
    expect(decoded.members).toHaveLength(members.length);
    for (let i = 0; i < members.length; i++) {
      const got = decoded.members[i];
      const want = members[i];
      if (got === undefined || want === undefined) {
        throw new Error(`missing member at index ${i}`);
      }
      expect(got.id).toBe(want.ID);
      expect(got.addr).toBe(want.Addr);
    }
  });
});

describe("AddVoterRequest conformance", () => {
  const fixture = requireFixture("AddVoterRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeAddVoterRequest({
      id: fixture.struct.ID as string,
      addr: fixture.struct.Addr as string,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeAddVoterRequest(wantBytes);
    expect(decoded.id).toBe(fixture.struct.ID);
    expect(decoded.addr).toBe(fixture.struct.Addr);
  });
});

describe("RemoveVoterRequest conformance", () => {
  const fixture = requireFixture("RemoveVoterRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeRemoveVoterRequest({ id: fixture.struct.ID as string });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeRemoveVoterRequest(wantBytes);
    expect(decoded.id).toBe(fixture.struct.ID);
  });
});

interface FixtureSegmentInfo {
  readonly Base: number;
  readonly LogSize: number;
  readonly IdxSize: number;
}

describe("ListSegmentsRequest conformance", () => {
  const fixture = requireFixture("ListSegmentsRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeListSegmentsRequest({
      topic: fixture.struct.Topic as string,
      partition: fixture.struct.Partition as number,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeListSegmentsRequest(wantBytes);
    expect(decoded.topic).toBe(fixture.struct.Topic);
    expect(decoded.partition).toBe(fixture.struct.Partition);
  });
});

describe("ListSegmentsResponse conformance", () => {
  const fixture = requireFixture("ListSegmentsResponse");
  const wantBytes = fromHex(fixture.hex);
  const segments = fixture.struct.Segments as readonly FixtureSegmentInfo[];

  it("encodes to the reference byte sequence", () => {
    const got = encodeListSegmentsResponse({
      segments: segments.map((s) => ({
        base: BigInt(s.Base),
        logSize: BigInt(s.LogSize),
        idxSize: BigInt(s.IdxSize),
      })),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeListSegmentsResponse(wantBytes);
    expect(decoded.segments).toHaveLength(segments.length);
    for (let i = 0; i < segments.length; i++) {
      const got = decoded.segments[i];
      const want = segments[i];
      if (got === undefined || want === undefined) {
        throw new Error(`missing segment at index ${i}`);
      }
      expect(got.base).toBe(BigInt(want.Base));
      expect(got.logSize).toBe(BigInt(want.LogSize));
      expect(got.idxSize).toBe(BigInt(want.IdxSize));
    }
  });
});

describe("FetchSegmentChunkRequest conformance", () => {
  const fixture = requireFixture("FetchSegmentChunkRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeFetchSegmentChunkRequest({
      topic: fixture.struct.Topic as string,
      partition: fixture.struct.Partition as number,
      base: BigInt(fixture.struct.Base as number),
      kind: fixture.struct.Kind as 0 | 1,
      offset: BigInt(fixture.struct.Offset as number),
      maxBytes: fixture.struct.MaxBytes as number,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeFetchSegmentChunkRequest(wantBytes);
    expect(decoded.topic).toBe(fixture.struct.Topic);
    expect(decoded.partition).toBe(fixture.struct.Partition);
    expect(decoded.base).toBe(BigInt(fixture.struct.Base as number));
    expect(decoded.kind).toBe(fixture.struct.Kind);
    expect(decoded.offset).toBe(BigInt(fixture.struct.Offset as number));
    expect(decoded.maxBytes).toBe(fixture.struct.MaxBytes);
  });
});

describe("FetchSegmentChunkResponse conformance", () => {
  const fixture = requireFixture("FetchSegmentChunkResponse");
  const wantBytes = fromHex(fixture.hex);
  const want = base64Decode(fixture.struct.Bytes_b64 as string);

  it("encodes to the reference byte sequence", () => {
    const got = encodeFetchSegmentChunkResponse({ bytes: want });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeFetchSegmentChunkResponse(wantBytes);
    expect(toHex(decoded.bytes)).toBe(toHex(want));
  });
});

interface FixtureWireRecord {
  Offset: number;
  Timestamp: number;
  Key_b64: string;
  Value_b64: string;
  HeaderKeys: readonly string[];
}

function wireRecordFromFixture(src: FixtureWireRecord) {
  return {
    offset: BigInt(src.Offset),
    timestamp: BigInt(src.Timestamp),
    key: base64Decode(src.Key_b64),
    value: base64Decode(src.Value_b64),
    headers: [],
  };
}

describe("FetchResponse conformance", () => {
  const fixture = requireFixture("FetchResponse");
  const wantBytes = fromHex(fixture.hex);
  const recs = fixture.struct.Records as readonly FixtureWireRecord[];

  it("encodes to the reference byte sequence", () => {
    const got = encodeFetchResponse({
      codec: fixture.struct.Codec as Codec,
      records: recs.map(wireRecordFromFixture),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeFetchResponse(wantBytes);
    expect(decoded.codec).toBe(fixture.struct.Codec);
    expect(decoded.records).toHaveLength(recs.length);
    for (let i = 0; i < recs.length; i++) {
      const got = decoded.records[i];
      const want = recs[i];
      if (want === undefined || got === undefined) {
        throw new Error(`missing record at index ${i}`);
      }
      expect(got.offset).toBe(BigInt(want.Offset));
      expect(got.timestamp).toBe(BigInt(want.Timestamp));
      expect(toHex(got.key)).toBe(toHex(base64Decode(want.Key_b64)));
      expect(toHex(got.value)).toBe(toHex(base64Decode(want.Value_b64)));
    }
  });
});

describe("FetchResponse_LZ4 conformance", () => {
  const fixture = requireFixture("FetchResponse_LZ4");
  const wantBytes = fromHex(fixture.hex);
  const recs = fixture.struct.Records as readonly FixtureWireRecord[];

  it("decodes the LZ4-compressed payload to the reference records", () => {
    const decoded = decodeFetchResponse(wantBytes);
    expect(decoded.codec).toBe(fixture.struct.Codec);
    expect(decoded.records).toHaveLength(recs.length);
    for (let i = 0; i < recs.length; i++) {
      const got = decoded.records[i];
      const want = recs[i];
      if (want === undefined || got === undefined) {
        throw new Error(`missing record at index ${i}`);
      }
      expect(got.offset).toBe(BigInt(want.Offset));
      expect(got.timestamp).toBe(BigInt(want.Timestamp));
      expect(toHex(got.key)).toBe(toHex(base64Decode(want.Key_b64)));
      expect(toHex(got.value)).toBe(toHex(base64Decode(want.Value_b64)));
    }
  });
});

describe("ProduceBatchRequest conformance", () => {
  const fixture = requireFixture("ProduceBatchRequest");
  const wantBytes = fromHex(fixture.hex);
  const recs = fixture.struct.Records as readonly FixtureWireRecord[];

  it("encodes to the reference byte sequence", () => {
    const got = encodeProduceBatchRequest({
      topic: fixture.struct.Topic as string,
      partition: fixture.struct.Partition as number,
      codec: fixture.struct.Codec as Codec,
      records: recs.map(wireRecordFromFixture),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeProduceBatchRequest(wantBytes);
    expect(decoded.topic).toBe(fixture.struct.Topic);
    expect(decoded.partition).toBe(fixture.struct.Partition);
    expect(decoded.codec).toBe(fixture.struct.Codec);
    expect(decoded.records).toHaveLength(recs.length);
  });
});

describe("ProduceBatchResponse conformance", () => {
  const fixture = requireFixture("ProduceBatchResponse");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeProduceBatchResponse({
      baseOffset: BigInt(fixture.struct.BaseOffset as number),
      count: fixture.struct.Count as number,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeProduceBatchResponse(wantBytes);
    expect(decoded.baseOffset).toBe(BigInt(fixture.struct.BaseOffset as number));
    expect(decoded.count).toBe(fixture.struct.Count);
  });
});

describe("CommitRequest conformance", () => {
  const fixture = requireFixture("CommitRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeCommitRequest({
      group: fixture.struct.Group as string,
      topic: fixture.struct.Topic as string,
      partition: fixture.struct.Partition as number,
      offset: BigInt(fixture.struct.Offset as number),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeCommitRequest(wantBytes);
    expect(decoded.group).toBe(fixture.struct.Group);
    expect(decoded.topic).toBe(fixture.struct.Topic);
    expect(decoded.partition).toBe(fixture.struct.Partition);
    expect(decoded.offset).toBe(BigInt(fixture.struct.Offset as number));
  });
});

describe("JoinGroupRequest conformance", () => {
  const fixture = requireFixture("JoinGroupRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeJoinGroupRequest({
      group: fixture.struct.Group as string,
      memberID: fixture.struct.MemberID as string,
      topics: fixture.struct.Topics as readonly string[],
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeJoinGroupRequest(wantBytes);
    expect(decoded.group).toBe(fixture.struct.Group);
    expect(decoded.memberID).toBe(fixture.struct.MemberID);
    expect(decoded.topics).toEqual(fixture.struct.Topics);
  });
});

describe("JoinGroupResponse conformance", () => {
  const fixture = requireFixture("JoinGroupResponse");
  const wantBytes = fromHex(fixture.hex);
  type FixtureAssignment = { Topic: string; Partition: number; CommittedOffset: number };
  const assignments = fixture.struct.Assignments as readonly FixtureAssignment[];

  it("encodes to the reference byte sequence", () => {
    const got = encodeJoinGroupResponse({
      memberID: fixture.struct.MemberID as string,
      generation: fixture.struct.Generation as number,
      assignments: assignments.map((a) => ({
        topic: a.Topic,
        partition: a.Partition,
        committedOffset: BigInt(a.CommittedOffset),
      })),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeJoinGroupResponse(wantBytes);
    expect(decoded.memberID).toBe(fixture.struct.MemberID);
    expect(decoded.generation).toBe(fixture.struct.Generation);
    expect(decoded.assignments).toHaveLength(assignments.length);
    for (let i = 0; i < assignments.length; i++) {
      const got = decoded.assignments[i];
      const want = assignments[i];
      if (got === undefined || want === undefined) {
        throw new Error(`missing assignment at index ${i}`);
      }
      expect(got.topic).toBe(want.Topic);
      expect(got.partition).toBe(want.Partition);
      expect(got.committedOffset).toBe(BigInt(want.CommittedOffset));
    }
  });
});

describe("HeartbeatRequest conformance", () => {
  const fixture = requireFixture("HeartbeatRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeHeartbeatRequest({
      group: fixture.struct.Group as string,
      memberID: fixture.struct.MemberID as string,
      generation: fixture.struct.Generation as number,
      maxWaitMs: fixture.struct.MaxWaitMs as number,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeHeartbeatRequest(wantBytes);
    expect(decoded.group).toBe(fixture.struct.Group);
    expect(decoded.memberID).toBe(fixture.struct.MemberID);
    expect(decoded.generation).toBe(fixture.struct.Generation);
    expect(decoded.maxWaitMs).toBe(fixture.struct.MaxWaitMs);
  });
});

describe("HeartbeatResponse conformance", () => {
  const fixture = requireFixture("HeartbeatResponse");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeHeartbeatResponse({
      rebalanceNeeded: fixture.struct.RebalanceNeeded as boolean,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeHeartbeatResponse(wantBytes);
    expect(decoded.rebalanceNeeded).toBe(fixture.struct.RebalanceNeeded);
  });
});

describe("LeaveGroupRequest conformance", () => {
  const fixture = requireFixture("LeaveGroupRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeLeaveGroupRequest({
      group: fixture.struct.Group as string,
      memberID: fixture.struct.MemberID as string,
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeLeaveGroupRequest(wantBytes);
    expect(decoded.group).toBe(fixture.struct.Group);
    expect(decoded.memberID).toBe(fixture.struct.MemberID);
  });
});

interface FixtureTopicConfig {
  readonly Name: string;
  readonly PartitionCount: number;
  readonly RetentionMs: number;
  readonly SegmentBytes: number;
  readonly Account: string;
}

describe("ListTopicsRequest conformance", () => {
  const fixture = requireFixture("ListTopicsRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence (empty body)", () => {
    const got = encodeListTopicsRequest();
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeListTopicsRequest(wantBytes);
    expect(decoded).toEqual({});
  });
});

describe("ListTopicsResponse conformance", () => {
  const fixture = requireFixture("ListTopicsResponse");
  const wantBytes = fromHex(fixture.hex);
  const topics = fixture.struct.Topics as readonly FixtureTopicConfig[];

  it("encodes to the reference byte sequence", () => {
    const got = encodeListTopicsResponse({
      topics: topics.map((t) => ({
        name: t.Name,
        partitionCount: t.PartitionCount,
        retentionMs: BigInt(t.RetentionMs),
        segmentBytes: BigInt(t.SegmentBytes),
        account: t.Account,
      })),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeListTopicsResponse(wantBytes);
    expect(decoded.topics).toHaveLength(topics.length);
    for (let i = 0; i < topics.length; i++) {
      const got = decoded.topics[i];
      const want = topics[i];
      if (got === undefined || want === undefined) {
        throw new Error(`missing topic at index ${i}`);
      }
      expect(got.name).toBe(want.Name);
      expect(got.partitionCount).toBe(want.PartitionCount);
      expect(got.retentionMs).toBe(BigInt(want.RetentionMs));
      expect(got.segmentBytes).toBe(BigInt(want.SegmentBytes));
      expect(got.account).toBe(want.Account);
    }
  });
});

interface FixtureGroupSummary {
  readonly Name: string;
  readonly Generation: number;
  readonly MemberCount: number;
  readonly Topics: readonly string[];
}

describe("ListGroupsRequest conformance", () => {
  const fixture = requireFixture("ListGroupsRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence (empty body)", () => {
    const got = encodeListGroupsRequest();
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeListGroupsRequest(wantBytes);
    expect(decoded).toEqual({});
  });
});

describe("ListGroupsResponse conformance", () => {
  const fixture = requireFixture("ListGroupsResponse");
  const wantBytes = fromHex(fixture.hex);
  const groups = fixture.struct.Groups as readonly FixtureGroupSummary[];

  it("encodes to the reference byte sequence", () => {
    const got = encodeListGroupsResponse({
      groups: groups.map((g) => ({
        name: g.Name,
        generation: g.Generation,
        memberCount: g.MemberCount,
        topics: g.Topics,
      })),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeListGroupsResponse(wantBytes);
    expect(decoded.groups).toHaveLength(groups.length);
    for (let i = 0; i < groups.length; i++) {
      const got = decoded.groups[i];
      const want = groups[i];
      if (got === undefined || want === undefined) {
        throw new Error(`missing group at index ${i}`);
      }
      expect(got.name).toBe(want.Name);
      expect(got.generation).toBe(want.Generation);
      expect(got.memberCount).toBe(want.MemberCount);
      expect([...got.topics]).toEqual([...want.Topics]);
    }
  });
});

interface FixturePartitionRef {
  readonly Topic: string;
  readonly Index: number;
}

interface FixtureMemberAssignment {
  readonly MemberID: string;
  readonly Partitions: readonly FixturePartitionRef[];
}

describe("DescribeGroupRequest conformance", () => {
  const fixture = requireFixture("DescribeGroupRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeDescribeGroupRequest({ group: fixture.struct.Group as string });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeDescribeGroupRequest(wantBytes);
    expect(decoded.group).toBe(fixture.struct.Group);
  });
});

describe("DescribeGroupResponse conformance", () => {
  const fixture = requireFixture("DescribeGroupResponse");
  const wantBytes = fromHex(fixture.hex);
  const members = fixture.struct.Members as readonly FixtureMemberAssignment[];
  const topics = fixture.struct.Topics as readonly string[];

  it("encodes to the reference byte sequence", () => {
    const got = encodeDescribeGroupResponse({
      name: fixture.struct.Name as string,
      generation: fixture.struct.Generation as number,
      topics,
      members: members.map((m) => ({
        memberID: m.MemberID,
        partitions: m.Partitions.map((p) => ({ topic: p.Topic, partition: p.Index })),
      })),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeDescribeGroupResponse(wantBytes);
    expect(decoded.name).toBe(fixture.struct.Name);
    expect(decoded.generation).toBe(fixture.struct.Generation);
    expect([...decoded.topics]).toEqual([...topics]);
    expect(decoded.members).toHaveLength(members.length);
    for (let i = 0; i < members.length; i++) {
      const got = decoded.members[i];
      const want = members[i];
      if (got === undefined || want === undefined) {
        throw new Error(`missing member at index ${i}`);
      }
      expect(got.memberID).toBe(want.MemberID);
      expect(got.partitions).toHaveLength(want.Partitions.length);
      for (let j = 0; j < want.Partitions.length; j++) {
        const gp = got.partitions[j];
        const wp = want.Partitions[j];
        if (gp === undefined || wp === undefined) {
          throw new Error(`missing partition at index ${j}`);
        }
        expect(gp.topic).toBe(wp.Topic);
        expect(gp.partition).toBe(wp.Index);
      }
    }
  });
});

interface FixtureGroupOffsetEntry {
  readonly Topic: string;
  readonly Partition: number;
  readonly Committed: number;
  readonly HighWater: number;
}

describe("ListGroupOffsetsRequest conformance", () => {
  const fixture = requireFixture("ListGroupOffsetsRequest");
  const wantBytes = fromHex(fixture.hex);

  it("encodes to the reference byte sequence", () => {
    const got = encodeListGroupOffsetsRequest({ group: fixture.struct.Group as string });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeListGroupOffsetsRequest(wantBytes);
    expect(decoded.group).toBe(fixture.struct.Group);
  });
});

describe("ListGroupOffsetsResponse conformance", () => {
  const fixture = requireFixture("ListGroupOffsetsResponse");
  const wantBytes = fromHex(fixture.hex);
  const entries = fixture.struct.Entries as readonly FixtureGroupOffsetEntry[];

  it("encodes to the reference byte sequence", () => {
    const got = encodeListGroupOffsetsResponse({
      entries: entries.map((e) => ({
        topic: e.Topic,
        partition: e.Partition,
        committed: BigInt(e.Committed),
        highWater: BigInt(e.HighWater),
      })),
    });
    expect(toHex(got)).toBe(toHex(wantBytes));
  });

  it("round-trips through decode", () => {
    const decoded = decodeListGroupOffsetsResponse(wantBytes);
    expect(decoded.entries).toHaveLength(entries.length);
    for (let i = 0; i < entries.length; i++) {
      const got = decoded.entries[i];
      const want = entries[i];
      if (got === undefined || want === undefined) {
        throw new Error(`missing entry at index ${i}`);
      }
      expect(got.topic).toBe(want.Topic);
      expect(got.partition).toBe(want.Partition);
      expect(got.committed).toBe(BigInt(want.Committed));
      expect(got.highWater).toBe(BigInt(want.HighWater));
    }
  });
});

function base64Decode(b64: string): Uint8Array {
  // Node 20 has atob in the global scope; use it for small payloads
  // without pulling Buffer into the public surface.
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) {
    out[i] = bin.charCodeAt(i);
  }
  return out;
}
