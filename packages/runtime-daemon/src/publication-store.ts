import { closeSync, lstatSync, openSync, statSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";
import { businessCodes, type ErrorCode } from "@silvermoon-ai/runtime-protocol";
import { BusinessError, record, type StaleDetails } from "./rpc.js";

export type Pair = { root: string | null; fence: string | null };
export type Quarantine =
  | "checkpoint-mismatch"
  | "unexpected-pair"
  | "invalid-prepared"
  | "candidate-unverified"
  | "continuity-unverified";
export type Checkpoint = Pair & { generation: string | null };
export type FactWrite = {
  table: "executions" | "policies" | "sessions" | "notes";
  key: string;
  version: number;
  value: unknown;
};
export type Plan = {
  candidate: string | null;
  generation: string | null;
  result: unknown;
  facts?: readonly FactWrite[];
};
export type State =
  "received" | "prepared" | "unknown" | "committed" | "failed";
export type Entry = {
  key: string;
  fingerprint: string;
  scope: string;
  attempt: string;
  state: State;
  base: Checkpoint | null;
  candidate: string | null;
  fence: string | null;
  cancel: string | null;
  cancelValue: string | null;
  plan: Plan | null;
  inputs: unknown;
  failed: BusinessError | null;
  cleanup: boolean;
};

const tables = ["executions", "policies", "sessions", "notes"] as const;
const schema = `
  CREATE TABLE home_meta (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), home_id TEXT NOT NULL,
    expired_through INTEGER NOT NULL DEFAULT -1
  ) STRICT;
  CREATE TABLE squad_state (
    scope TEXT PRIMARY KEY, generation TEXT, root TEXT, fence TEXT,
    quarantine TEXT
  ) STRICT;
  CREATE TABLE published_roots (
    scope TEXT NOT NULL, root TEXT NOT NULL, PRIMARY KEY(scope,root)
  ) STRICT;
  CREATE TABLE requests (
    key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, scope TEXT NOT NULL,
    attempt TEXT UNIQUE NOT NULL, t INTEGER NOT NULL, retain_until INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('received','prepared','unknown','committed','failed')),
    base TEXT, candidate TEXT, fence TEXT, cancel TEXT, cancel_value TEXT, plan TEXT, inputs TEXT NOT NULL,
    error_code TEXT, error_index INTEGER, cleanup INTEGER NOT NULL DEFAULT 0 CHECK(cleanup IN (0,1))
  ) STRICT;
  CREATE INDEX requests_scope ON requests(scope,state);
  CREATE INDEX requests_expiry ON requests(t,retain_until);
  CREATE TABLE protection_gc (
    scope TEXT NOT NULL, attempt TEXT NOT NULL, candidate TEXT NOT NULL,
    terminal INTEGER NOT NULL DEFAULT 0 CHECK(terminal IN (0,1)),
    PRIMARY KEY (scope,attempt)
  ) STRICT;
  ${tables
    .map(
      (table) => `
    CREATE TABLE ${table} (
      scope TEXT NOT NULL, key TEXT NOT NULL, version INTEGER NOT NULL CHECK(version>0),
      value TEXT NOT NULL CHECK(json_valid(value)),
      PRIMARY KEY(scope,key,version)
    ) WITHOUT ROWID, STRICT;
  `,
    )
    .join("")}
  PRAGMA user_version=1;
`;

const json = (value: unknown) => {
  const text = JSON.stringify(value);
  if (text === undefined) throw new Error("INVALID_PUBLICATION_JSON");
  return text;
};
const text = (value: unknown) => {
  if (typeof value !== "string") throw new Error("INVALID_FACT_TEXT");
  return value;
};
const nullable = (value: unknown) => (value === null ? null : text(value));

function decodeCheckpoint(value: unknown): Checkpoint {
  if (!record(value)) throw new Error("INVALID_CHECKPOINT");
  return {
    root: nullable(value["root"]),
    fence: nullable(value["fence"]),
    generation: nullable(value["generation"]),
  };
}

function decodeFact(value: unknown): FactWrite {
  if (!record(value) || !Object.hasOwn(value, "value"))
    throw new Error("INVALID_FACT_WRITE");
  const table = tables.find((item) => item === value["table"]);
  const version = value["version"];
  if (
    !table ||
    typeof version !== "number" ||
    !Number.isSafeInteger(version) ||
    version < 1
  )
    throw new Error("INVALID_FACT_WRITE");
  return { table, version, key: text(value["key"]), value: value["value"] };
}

function decodePlan(value: unknown): Plan {
  if (!record(value) || !Object.hasOwn(value, "result"))
    throw new Error("INVALID_PUBLICATION_PLAN");
  const facts = value["facts"];
  if (facts !== undefined && !Array.isArray(facts))
    throw new Error("INVALID_PUBLICATION_PLAN");
  return {
    candidate: nullable(value["candidate"]),
    generation: nullable(value["generation"]),
    result: value["result"],
    ...(facts === undefined ? {} : { facts: facts.map(decodeFact) }),
  };
}

function staleDetails(value: unknown): StaleDetails | undefined {
  if (value === undefined) return undefined;
  if (!record(value) || typeof value["reason"] !== "string" || !value["reason"])
    throw new Error("INVALID_RECORDED_ERROR_DETAILS");
  const { reason, generation, rev, bundleCid, version } = value;
  if (
    typeof generation === "string" &&
    typeof rev === "number" &&
    Number.isSafeInteger(rev)
  )
    return { reason, generation, rev };
  if (typeof generation === "string" && typeof bundleCid === "string")
    return { reason, generation, bundleCid };
  if (typeof version === "number" && Number.isSafeInteger(version))
    return { reason, version };
  throw new Error("INVALID_RECORDED_ERROR_DETAILS");
}

function decodeEntry(row: Record<string, unknown>): Entry {
  const { state, cleanup } = row;
  if (
    state !== "received" &&
    state !== "prepared" &&
    state !== "unknown" &&
    state !== "committed" &&
    state !== "failed"
  )
    throw new Error("INVALID_REQUEST_STATE");
  const code = row["error_code"];
  const index = row["error_index"];
  if (
    (code !== null &&
      (typeof code !== "string" || !Object.hasOwn(businessCodes, code))) ||
    (index !== null && typeof index !== "number")
  )
    throw new Error("INVALID_RECORDED_ERROR");
  if (cleanup !== 0 && cleanup !== 1) throw new Error("INVALID_CLEANUP_STATE");
  const plan: unknown =
    row["plan"] === null ? null : JSON.parse(text(row["plan"]));
  const details =
    state === "failed" && code === "STALE" && record(plan)
      ? staleDetails(plan["staleDetails"])
      : undefined;
  return {
    key: text(row["key"]),
    fingerprint: text(row["fingerprint"]),
    scope: text(row["scope"]),
    attempt: text(row["attempt"]),
    state,
    base:
      row["base"] === null
        ? null
        : decodeCheckpoint(JSON.parse(text(row["base"]))),
    candidate: nullable(row["candidate"]),
    fence: nullable(row["fence"]),
    cancel: nullable(row["cancel"]),
    cancelValue: nullable(row["cancel_value"]),
    plan: plan === null ? null : decodePlan(plan),
    inputs: JSON.parse(text(row["inputs"])),
    failed:
      code === null
        ? null
        : new BusinessError(code as ErrorCode, index ?? undefined, details),
    cleanup: cleanup === 1,
  };
}

function assertFile(path: string) {
  const stat = lstatSync(path);
  if (
    !stat.isFile() ||
    stat.nlink !== 1 ||
    (process.platform !== "win32" &&
      (stat.uid !== process.geteuid?.() || (stat.mode & 0o077) !== 0))
  )
    throw new Error("FACT_FILE_UNTRUSTED");
  return stat;
}

function optionalFile(path: string) {
  try {
    return assertFile(path);
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT")
      return;
    throw error;
  }
}

function factFiles(path: string) {
  const file = assertFile(path);
  const wal = optionalFile(path + "-wal");
  const shm = optionalFile(path + "-shm");
  const journal = optionalFile(path + "-journal");
  return { file, wal, shm, journal };
}

function readBinding(db: DatabaseSync) {
  const rows = db.prepare("SELECT singleton, home_id FROM home_meta").all();
  if (
    rows.length !== 1 ||
    rows[0]?.["singleton"] !== 1 ||
    typeof rows[0]["home_id"] !== "string"
  )
    throw new Error("FACT_SCHEMA_OR_BINDING_INVALID");
  return rows[0]["home_id"];
}

function binding(db: DatabaseSync) {
  if (
    db.prepare("PRAGMA user_version").get()?.["user_version"] !== 1 ||
    db.prepare("PRAGMA quick_check").get()?.["quick_check"] !== "ok"
  )
    throw new Error("FACT_SCHEMA_OR_BINDING_INVALID");
  db.prepare("SELECT quarantine FROM squad_state LIMIT 0");
  return readBinding(db);
}

export function readFactStore<T>(
  home: string,
  read: (db: DatabaseSync, encoded: string, fileId: string) => T,
) {
  const path = join(home, "runtime.sqlite");
  const { file, wal, shm, journal } = factFiles(path);
  if (journal || (wal?.size && !shm)) throw new Error("FACT_RECOVERY_REQUIRED");
  const uri = pathToFileURL(path);
  if (!wal?.size) uri.searchParams.set("immutable", "1");
  using db = new DatabaseSync(uri, { readOnly: true, timeout: 0 });
  db.exec("PRAGMA trusted_schema=OFF");
  const encoded = binding(db);
  const current = factFiles(path).file;
  if (current.dev !== file.dev || current.ino !== file.ino)
    throw new Error("FACT_FILE_REPLACED");
  return read(db, encoded, `${file.dev}:${file.ino}`);
}

export function bindingEvidence(db: DatabaseSync) {
  return {
    checkpoints: db
      .prepare(
        "SELECT scope,root,fence,generation FROM squad_state ORDER BY scope",
      )
      .all()
      .map((row) => ({ scope: text(row.scope), ...decodeCheckpoint(row) })),
    pending: db
      .prepare(
        "SELECT * FROM requests WHERE state IN ('received','prepared','unknown') ORDER BY t,key",
      )
      .all()
      .map(decodeEntry),
  };
}

export function openFactStore(
  home: string,
  homeId: string,
  initialize: boolean,
  assertActive?: () => void,
) {
  if (!statSync(home).isDirectory() || !homeId)
    throw new Error("FACT_HOME_INVALID");
  const path = join(home, "runtime.sqlite");
  if (initialize) closeSync(openSync(path, "wx", 0o600));
  factFiles(path);
  if (!initialize && readFactStore(home, (_, encoded) => encoded) !== homeId)
    throw new Error("FACT_SCHEMA_OR_BINDING_INVALID");
  const db = new DatabaseSync(path, { timeout: 0 });
  let bound = false;
  try {
    if (db.prepare("PRAGMA journal_mode=WAL").get()?.["journal_mode"] !== "wal")
      throw new Error("FACT_WAL_UNAVAILABLE");
    db.exec(
      "PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA trusted_schema=OFF",
    );
    if (
      db.prepare("PRAGMA synchronous").get()?.["synchronous"] !== 2 ||
      db.prepare("PRAGMA foreign_keys").get()?.["foreign_keys"] !== 1
    )
      throw new Error("FACT_DURABILITY_UNAVAILABLE");
    if (initialize)
      transaction(() => {
        db.exec(schema);
        db.prepare("INSERT INTO home_meta(singleton,home_id) VALUES(1,?)").run(
          homeId,
        );
      });
    if (binding(db) !== homeId)
      throw new Error("FACT_SCHEMA_OR_BINDING_INVALID");
    bound = true;
  } catch (error) {
    db.close();
    throw error;
  }

  function transaction<T>(operation: () => T): T {
    db.exec("BEGIN IMMEDIATE");
    try {
      assertActive?.();
      if (bound && readBinding(db) !== homeId)
        throw new Error("FACT_SCHEMA_OR_BINDING_INVALID");
      const result = operation();
      db.exec("COMMIT");
      return result;
    } catch (error) {
      if (db.isTransaction) db.exec("ROLLBACK");
      throw error;
    }
  }

  function entry(key: string) {
    const row = db.prepare("SELECT * FROM requests WHERE key=?").get(key);
    return row && decodeEntry(row);
  }

  function checkPoint(
    scope: string,
    value: Checkpoint,
    quarantine: Quarantine | null,
  ) {
    db.prepare(
      `INSERT INTO squad_state(scope,generation,root,fence,quarantine) VALUES(?,?,?,?,?)
      ON CONFLICT(scope) DO UPDATE SET generation=excluded.generation, root=excluded.root,
        fence=excluded.fence, quarantine=coalesce(squad_state.quarantine,excluded.quarantine)`,
    ).run(scope, value.generation, value.root, value.fence, quarantine);
  }

  function writeFacts(scope: string, facts: readonly FactWrite[]) {
    for (const fact of facts) {
      const { table, key, version, value } = decodeFact(fact);
      const latest =
        db
          .prepare(
            `SELECT max(version) AS version FROM ${table} WHERE scope=? AND key=?`,
          )
          .get(scope, key)?.["version"] ?? 0;
      if (latest !== version - 1) throw new Error("FACT_VERSION_CONFLICT");
      db.prepare(`INSERT INTO ${table} VALUES(?,?,?,?)`).run(
        scope,
        key,
        version,
        json(value),
      );
    }
  }

  return {
    close: () => db.close(),
    entry,
    checkpoint(scope: string): Checkpoint {
      const row = db
        .prepare("SELECT generation,root,fence FROM squad_state WHERE scope=?")
        .get(scope);
      return row
        ? decodeCheckpoint(row)
        : { root: null, fence: null, generation: null };
    },
    scopes() {
      return db
        .prepare("SELECT scope FROM squad_state ORDER BY scope")
        .all()
        .map((row) => text(row["scope"]));
    },
    pinCanRemove(scope: string, attempt: string, cid: string) {
      return !!db
        .prepare(
          `SELECT 1 FROM protection_gc WHERE scope=? AND attempt=?
        AND candidate=? AND terminal=1`,
        )
        .get(scope, attempt, cid);
    },
    belongs(scope: string, root: string) {
      return !!db
        .prepare("SELECT 1 FROM published_roots WHERE scope=? AND root=?")
        .get(scope, root);
    },
    factVersion(table: FactWrite["table"], scope: string, key: string) {
      if (!tables.includes(table)) throw new Error("INVALID_FACT_TABLE");
      const version =
        db
          .prepare(
            `SELECT max(version) AS version FROM ${table} WHERE scope=? AND key=?`,
          )
          .get(scope, key)?.["version"] ?? 0;
      if (typeof version !== "number") throw new Error("INVALID_FACT_VERSION");
      return version;
    },
    fact(table: FactWrite["table"], scope: string, key: string) {
      if (!tables.includes(table)) throw new Error("INVALID_FACT_TABLE");
      const row = db
        .prepare(
          `SELECT value FROM ${table} WHERE scope=? AND key=? ORDER BY version DESC LIMIT 1`,
        )
        .get(scope, key);
      return row
        ? { value: JSON.parse(text(row["value"])) as unknown }
        : undefined;
    },
    facts(
      table: FactWrite["table"],
      scope: string,
    ): { key: string; value: unknown }[] {
      if (!tables.includes(table)) throw new Error("INVALID_FACT_TABLE");
      return db
        .prepare(
          `
        SELECT key,value FROM ${table} AS current WHERE scope=?
        AND version=(SELECT max(version) FROM ${table} WHERE scope=current.scope AND key=current.key)
        ORDER BY key
      `,
        )
        .all(scope)
        .map((row) => ({
          key: text(row["key"]),
          value: JSON.parse(text(row["value"])) as unknown,
        }));
    },
    blocked(scope: string) {
      return !!db
        .prepare(
          `SELECT 1 FROM squad_state WHERE scope=? AND quarantine IS NOT NULL
        UNION ALL SELECT 1 FROM requests WHERE scope=? AND state='unknown' LIMIT 1`,
        )
        .get(scope, scope);
    },
    quarantined(scope: string) {
      return !!db
        .prepare(
          "SELECT 1 FROM squad_state WHERE scope=? AND quarantine IS NOT NULL",
        )
        .get(scope);
    },
    quarantine(scope: string, reason: Quarantine) {
      transaction(() => {
        const store = db
          .prepare(
            "SELECT generation,root,fence FROM squad_state WHERE scope=?",
          )
          .get(scope);
        checkPoint(
          scope,
          store
            ? decodeCheckpoint(store)
            : { root: null, fence: null, generation: null },
          reason,
        );
      });
    },
    pending() {
      return db
        .prepare(
          "SELECT * FROM requests WHERE state IN ('received','prepared','unknown') OR cleanup=1 ORDER BY t,key",
        )
        .all()
        .map(decodeEntry);
    },
    expiry(timestamp: number) {
      const mark = db
        .prepare("SELECT expired_through FROM home_meta WHERE singleton=1")
        .get()?.["expired_through"];
      if (typeof mark !== "number") throw new Error("FACT_WATERMARK_INVALID");
      if (timestamp <= mark) throw new BusinessError("REQUEST_EXPIRED");
    },
    expire(now: number, ttlMs: number) {
      transaction(() => {
        const cutoff = now - ttlMs;
        const retained = db
          .prepare(
            `SELECT min(t) AS t FROM requests
          WHERE t<=? AND (retain_until>? OR cleanup=1 OR state NOT IN ('committed','failed'))`,
          )
          .get(cutoff, now)?.["t"];
        const through = typeof retained === "number" ? retained - 1 : cutoff;
        db.prepare(
          `DELETE FROM requests WHERE t<=? AND retain_until<=? AND cleanup=0
          AND state IN ('committed','failed')`,
        ).run(through, now);
        db.prepare(
          "UPDATE home_meta SET expired_through=max(expired_through,?) WHERE singleton=1",
        ).run(through);
      });
    },
    claim(input: {
      key: string;
      scope: string;
      fingerprint: string;
      timestamp: number;
      retainUntil: number;
      attempt: string;
      inputs: unknown;
    }) {
      transaction(() => {
        this.expiry(input.timestamp);
        db.prepare(
          `INSERT INTO requests(key,scope,fingerprint,t,retain_until,attempt,inputs,state)
          VALUES(?,?,?,?,?,?,?,'received')`,
        ).run(
          input.key,
          input.scope,
          input.fingerprint,
          input.timestamp,
          input.retainUntil,
          input.attempt,
          json(input.inputs),
        );
      });
    },
    protect(key: string, base: Checkpoint, candidate: string) {
      transaction(() => {
        change(
          db
            .prepare(
              `INSERT INTO protection_gc(scope,attempt,candidate)
          SELECT scope,attempt,? FROM requests WHERE key=? AND state='received'`,
            )
            .run(candidate, key),
        );
        change(
          db
            .prepare(
              `UPDATE requests SET base=?,candidate=?,cleanup=1
          WHERE key=? AND state='received'`,
            )
            .run(json(base), candidate, key),
        );
      });
    },
    prepare(key: string, fence: string, plan: Plan) {
      transaction(() => {
        db.exec("SAVEPOINT validate_plan");
        try {
          const current = entry(key);
          if (!current) throw new Error("REQUEST_MISSING");
          writeFacts(current.scope, plan.facts ?? []);
        } finally {
          db.exec("ROLLBACK TO validate_plan; RELEASE validate_plan");
        }
        change(
          db
            .prepare(
              `UPDATE requests SET state='prepared',fence=?,plan=?
          WHERE key=? AND state='received' AND candidate=? AND cleanup=1`,
            )
            .run(fence, json(decodePlan(plan)), key, plan.candidate),
        );
      });
    },
    unknown(key: string) {
      transaction(() => {
        change(
          db
            .prepare(
              "UPDATE requests SET state='unknown' WHERE key=? AND state IN ('prepared','unknown')",
            )
            .run(key),
        );
      });
    },
    cancel(key: string, token: string, value: string) {
      transaction(() => {
        change(
          db
            .prepare(
              "UPDATE requests SET cancel=?,cancel_value=? WHERE key=? AND state IN ('prepared','unknown') AND cancel IS NULL",
            )
            .run(token, value, key),
        );
      });
    },
    finish(
      current: Entry,
      checkpoint: Checkpoint,
      outcome: Plan | BusinessError,
      quarantine: Quarantine | null = null,
    ) {
      transaction(() => {
        if (outcome instanceof BusinessError) {
          change(
            db
              .prepare(
                "UPDATE requests SET state='failed',error_code=?,error_index=?,plan=coalesce(?,plan) WHERE key=? AND state=?",
              )
              .run(
                outcome.code,
                outcome.index ?? null,
                outcome.stale
                  ? json({
                      ...(current.plan ?? {
                        candidate: null,
                        generation: null,
                        result: null,
                      }),
                      staleDetails: outcome.stale,
                    })
                  : null,
                current.key,
                current.state,
              ),
          );
        } else {
          writeFacts(current.scope, outcome.facts ?? []);
          change(
            db
              .prepare(
                "UPDATE requests SET state='committed',plan=? WHERE key=? AND state=?",
              )
              .run(json(decodePlan(outcome)), current.key, current.state),
          );
          if (checkpoint.root)
            db.prepare("INSERT OR IGNORE INTO published_roots VALUES(?,?)").run(
              current.scope,
              checkpoint.root,
            );
        }
        if (current.cleanup)
          change(
            db
              .prepare(
                `UPDATE protection_gc SET terminal=1
          WHERE scope=? AND attempt=? AND terminal=0`,
              )
              .run(current.scope, current.attempt),
          );
        checkPoint(current.scope, checkpoint, quarantine);
      });
    },
    cleaned(key: string) {
      transaction(() => {
        change(
          db
            .prepare(
              "UPDATE requests SET cleanup=0 WHERE key=? AND state IN ('committed','failed')",
            )
            .run(key),
        );
      });
    },
  };
}

export function migrationFacts(db: DatabaseSync) {
  if (
    db
      .prepare(
        `
    SELECT 1 FROM squad_state WHERE quarantine IS NOT NULL
    UNION ALL SELECT 1 FROM requests WHERE state IN ('received','prepared','unknown') OR cleanup=1
    UNION ALL SELECT 1 FROM protection_gc WHERE terminal=0
    UNION ALL SELECT 1 FROM sqlite_schema WHERE type='trigger'
    LIMIT 1
  `,
      )
      .get()
  )
    throw new Error("PUBLICATION_MIGRATION_NOT_QUIESCENT");
  return {
    scopes: db
      .prepare(
        "SELECT scope,generation,root,fence FROM squad_state ORDER BY scope",
      )
      .all(),
    pins: db
      .prepare(
        "SELECT scope,attempt,candidate FROM protection_gc ORDER BY scope,attempt",
      )
      .all(),
    roots: db
      .prepare("SELECT scope,root FROM published_roots ORDER BY scope,root")
      .all(),
  };
}

export function switchFactBinding(
  home: string,
  before: string,
  after: string,
  verify: (db: DatabaseSync) => void,
) {
  const path = join(home, "runtime.sqlite");
  factFiles(path);
  using db = new DatabaseSync(path, { timeout: 0 });
  db.exec("PRAGMA synchronous=FULL; PRAGMA trusted_schema=OFF");
  db.exec("BEGIN IMMEDIATE");
  try {
    if (binding(db) !== before)
      throw new Error("FACT_SCHEMA_OR_BINDING_INVALID");
    verify(db);
    change(
      db
        .prepare(
          "UPDATE home_meta SET home_id=? WHERE singleton=1 AND home_id=?",
        )
        .run(after, before),
    );
    if (readBinding(db) !== after)
      throw new Error("FACT_SCHEMA_OR_BINDING_INVALID");
    db.exec("COMMIT");
  } catch (error) {
    if (db.isTransaction) db.exec("ROLLBACK");
    throw error;
  }
}

function change(result: { changes: number | bigint }) {
  if (result.changes !== 1) throw new Error("REQUEST_STATE_CONFLICT");
}
