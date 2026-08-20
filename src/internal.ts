import type { Neo4jRow } from './runner.js';

export const LABELS = [
  'FlueMeta',
  'FlueCounter',
  'FlueSubmission',
  'FlueSubmissionChunk',
  'FlueConversationStream',
  'FlueConversationBatch',
  'FlueConversationFoldCheckpoint',
  'FlueAttachment',
] as const;

export const MAX_BATCH_DATA_LENGTH = 12 * 1024 * 1024;

export function storageKey(namespace: string, ...parts: unknown[]): string {
  return JSON.stringify([namespace, ...parts]);
}

export function validateNamespace(value: string | undefined): string {
  const namespace = value ?? 'default';
  if (namespace.length === 0) {
    throw new TypeError('Neo4j adapter namespace must not be empty.');
  }
  return namespace;
}

export function integer(value: unknown, label: string): number {
  let parsed: number;
  if (typeof value === 'number') {
    parsed = value;
  } else if (typeof value === 'bigint') {
    parsed = Number(value);
  } else if (
    value !== null &&
    typeof value === 'object' &&
    'toNumber' in value &&
    typeof value.toNumber === 'function'
  ) {
    parsed = value.toNumber() as number;
  } else {
    parsed = Number.NaN;
  }

  if (!Number.isSafeInteger(parsed)) {
    throw new TypeError(`Persisted ${label} is not a safe integer.`);
  }
  return parsed;
}

export function optionalInteger(value: unknown, label: string): number | undefined {
  return value === null || value === undefined ? undefined : integer(value, label);
}

export function stringValue(value: unknown, label: string): string {
  if (typeof value !== 'string') {
    throw new TypeError(`Persisted ${label} is not a string.`);
  }
  return value;
}

export function optionalString(value: unknown, label: string): string | undefined {
  return value === null || value === undefined ? undefined : stringValue(value, label);
}

export function binaryValue(value: unknown, label: string): Uint8Array {
  if (value instanceof Int8Array) {
    return new Uint8Array(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength));
  }
  if (value instanceof Uint8Array) return new Uint8Array(value);
  if (value instanceof ArrayBuffer) return new Uint8Array(value.slice(0));
  if (
    value !== null &&
    typeof value === 'object' &&
    'buffer' in value &&
    value.buffer instanceof Uint8Array
  ) {
    return new Uint8Array(value.buffer);
  }
  throw new TypeError(`Persisted ${label} is not binary data.`);
}

/** Neo4j's Bolt byte-array parameter type is `Int8Array`. */
export function neo4jBytes(bytes: Uint8Array): Int8Array {
  return new Int8Array(bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength));
}

export function first(rows: Neo4jRow[]): Neo4jRow | undefined {
  return rows[0];
}

export function oversizedBatchReason(
  dataLength: number,
  records: readonly { type: string; id: string }[],
): string {
  const mb = (length: number) => `${(length / 1_048_576).toFixed(1)}MB`;
  let largest = records[0];
  let largestLength = 0;
  for (const record of records) {
    const length = JSON.stringify(record).length;
    if (length > largestLength) {
      largest = record;
      largestLength = length;
    }
  }
  return `The batch serializes to ~${mb(dataLength)}, above the 12MB per-append ceiling. The largest record is a "${largest?.type ?? 'unknown'}" record (id "${largest?.id ?? 'unknown'}") at ~${mb(largestLength)}. Oversized tool results and message content must be truncated before they are recorded (built-in tools cap results at 50KB).`;
}
