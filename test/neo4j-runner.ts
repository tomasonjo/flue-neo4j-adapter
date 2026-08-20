import type {
  Driver,
  ManagedTransaction,
  QueryResult,
  SessionConfig,
} from 'neo4j-driver';
import type {
  Neo4jParameters,
  Neo4jRow,
  Neo4jRunner,
} from '../src/index.js';

function rows(result: QueryResult): Neo4jRow[] {
  return result.records.map((record) => record.toObject());
}

function parameters(value: Neo4jParameters | undefined): Record<string, unknown> {
  return (value ?? {}) as Record<string, unknown>;
}

async function transactionQuery(
  tx: ManagedTransaction,
  cypher: string,
  params?: Neo4jParameters,
): Promise<Neo4jRow[]> {
  return rows(await tx.run(cypher, parameters(params)));
}

/** Official-driver runner used by the live contract tests and README example. */
export function createDriverRunner(
  driver: Driver,
  config: SessionConfig,
  closeDriver = true,
): Neo4jRunner {
  return {
    async query(cypher, params) {
      const session = driver.session(config);
      try {
        return rows(await session.run(cypher, parameters(params)));
      } finally {
        await session.close();
      }
    },
    async transaction(fn) {
      const session = driver.session(config);
      try {
        return await session.executeWrite((tx) =>
          fn({ query: (cypher, params) => transactionQuery(tx, cypher, params) }),
        );
      } finally {
        await session.close();
      }
    },
    async close() {
      if (closeDriver) await driver.close();
    },
  };
}
