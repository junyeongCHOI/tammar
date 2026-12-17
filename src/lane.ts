/** Signed 64-bit queue ID. Use bigint outside JavaScript's safe integer range. */
export type LaneId = number | bigint;

export interface LanePage {
  /** Exclusive lower bound. Omit for the first page, including INT64_MIN. */
  readonly after?: LaneId;
  /** Maximum IDs returned per page, 1..10000. */
  readonly limit: number;
}

export function laneParam(id: LaneId): LaneId {
  if (
    typeof id === 'bigint' ? id < -9223372036854775808n || id > 9223372036854775807n : !Number.isSafeInteger(id)
  ) {
    throw new RangeError('Expected a safe integer or signed 64-bit bigint lane ID');
  }
  return id;
}

export function readLane(text: string): LaneId {
  const n = Number(text);
  return Number.isSafeInteger(n) ? n : BigInt(text);
}
