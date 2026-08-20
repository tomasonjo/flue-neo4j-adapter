/** A single row returned by a Cypher query. */
export type Neo4jRow = Record<string, unknown>;

/** Values accepted by the adapter's parameterized Cypher queries. */
export type Neo4jParameter =
  | string
  | number
  | boolean
  | Uint8Array
  | Int8Array
  | null
  | readonly Neo4jParameter[]
  | { readonly [key: string]: Neo4jParameter };

export type Neo4jParameters = Readonly<Record<string, Neo4jParameter>>;

/**
 * Execute one Cypher statement and return each record as a plain object.
 *
 * Top-level queries must support both reads and writes. Schema statements
 * issued by `migrate()` must run as auto-commit statements rather than inside
 * the callback transaction used by {@link Neo4jRunner.transaction}.
 */
export type Neo4jQuery = (
  cypher: string,
  parameters?: Neo4jParameters,
) => Promise<Neo4jRow[]>;

/** The query-only surface available inside one managed write transaction. */
export interface Neo4jTransaction {
  query: Neo4jQuery;
}

/**
 * Driver seam used by the adapter.
 *
 * `transaction` must execute `fn` in one retryable write transaction, commit
 * when it resolves, and roll back when it throws. The official Neo4j driver's
 * `session.executeWrite()` method provides exactly those semantics.
 */
export interface Neo4jRunner {
  query: Neo4jQuery;
  transaction<T>(fn: (tx: Neo4jTransaction) => Promise<T>): Promise<T>;
  close(): void | Promise<void>;
}

export interface Neo4jAdapterOptions {
  /**
   * Logical isolation boundary inside a Neo4j database. Every key and query is
   * scoped to this value. Defaults to `default`.
   */
  namespace?: string;
}
