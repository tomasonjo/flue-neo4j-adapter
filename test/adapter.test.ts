import { describe, expect, it, vi } from 'vitest';
import { neo4j } from '../src/index.js';
import type { Neo4jQuery, Neo4jRunner } from '../src/index.js';

function fakeRunner() {
  const close = vi.fn(async () => undefined);
  const query: Neo4jQuery = vi.fn(async (cypher) => {
    if (cypher.includes('count(n) > 0 AS populated')) return [{ populated: false }];
    if (cypher.includes('RETURN current.value AS value')) {
      return [{ value: '1', adapterSchemaVersion: '2' }];
    }
    if (cypher.includes("m.name = 'format_version'")) {
      return [{ value: '1', adapterSchemaVersion: '2' }];
    }
    if (cypher.includes('RETURN m.value AS value')) return [];
    return [];
  });
  const runner: Neo4jRunner = {
    query,
    transaction: (fn) => fn({ query }),
    close,
  };
  return { runner, query, close };
}

describe('neo4j adapter factory', () => {
  it('requires migration before connecting', () => {
    const { runner } = fakeRunner();
    expect(() => neo4j(runner).connect()).toThrow(/successful migrate/);
  });

  it('rejects an empty namespace', () => {
    const { runner } = fakeRunner();
    expect(() => neo4j(runner, { namespace: '' })).toThrow(/must not be empty/);
  });

  it('closes the runner once', async () => {
    const { runner, close } = fakeRunner();
    const adapter = neo4j(runner);
    await adapter.close?.();
    await adapter.close?.();
    expect(close).toHaveBeenCalledTimes(1);
  });

  it('provides all three stores after a successful migration', async () => {
    const { runner } = fakeRunner();
    const adapter = neo4j(runner, { namespace: 'unit-test' });
    await adapter.migrate?.();
    expect(adapter.connect()).toEqual({
      submissionStore: expect.any(Object),
      conversationStreamStore: expect.any(Object),
      attachmentStore: expect.any(Object),
    });
  });
});
