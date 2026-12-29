import { createHash } from "node:crypto";
import {
  closeSync,
  existsSync,
  lstatSync,
  openSync,
  unlinkSync,
} from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import type { Pair } from "./publication-store.js";

const partitions = [
  "/tasks",
  "/roles",
  "/templates",
  "/checkers",
  "/wiki",
  "/tags",
] as const;
const hash = (value: string) =>
  createHash("sha256").update(value).digest("hex");
const schema = `
  CREATE TABLE IF NOT EXISTS partitions (
    scope TEXT NOT NULL, path TEXT NOT NULL, source_cid TEXT,
    entries TEXT NOT NULL, count INTEGER NOT NULL, digest TEXT NOT NULL,
    PRIMARY KEY (scope,path)
  ) STRICT;
  PRAGMA user_version=1;
`;

function openFiles(path: string) {
  const files = [path, `${path}-journal`, `${path}-wal`, `${path}-shm`].filter(
    (name) => {
      try {
        const info = lstatSync(name);
        if (!info.isFile() || info.nlink !== 1)
          throw new Error("DERIVED_FILE_UNTRUSTED");
        return true;
      } catch (error) {
        if (
          error instanceof Error &&
          "code" in error &&
          error.code === "ENOENT"
        )
          return false;
        throw error;
      }
    },
  );
  if (!existsSync(path)) closeSync(openSync(path, "wx", 0o600));
  return files;
}

function open(home: string) {
  const path = join(home, "derived.sqlite");
  openFiles(path);
  const db = new DatabaseSync(path);
  try {
    const version = db.prepare("PRAGMA user_version").get()?.["user_version"];
    if (version !== 0 && version !== 1) throw new Error("DERIVED_VERSION");
    if (db.prepare("PRAGMA quick_check").get()?.["quick_check"] !== "ok")
      throw new Error("DERIVED_CORRUPT");
    db.exec(schema);
    return db;
  } catch (error) {
    db.close();
    if (
      !(error instanceof Error) ||
      (!["DERIVED_VERSION", "DERIVED_CORRUPT"].includes(error.message) &&
        (!("errcode" in error) ||
          ![11, 26].includes(Number(error.errcode) & 255)))
    )
      throw error;
    for (const file of openFiles(path)) unlinkSync(file);
    closeSync(openSync(path, "wx", 0o600));
    const rebuilt = new DatabaseSync(path);
    try {
      rebuilt.exec(schema);
      return rebuilt;
    } catch (failure) {
      rebuilt.close();
      throw failure;
    }
  }
}

export async function restoreIndexes(input: {
  home: string;
  scopes: readonly string[];
  pair(scope: string): Promise<Pair>;
  resolve(path: string, root: string): Promise<string | null>;
  list(root: string): Promise<unknown[]>;
}) {
  const db = open(input.home);
  try {
    for (const scope of input.scopes) {
      const base = await input.pair(scope);
      if (!base.root) continue;
      const replacements = [];
      for (const path of partitions) {
        const cid = await input.resolve(path, base.root);
        const row = db
          .prepare(
            "SELECT source_cid,entries,count,digest FROM partitions WHERE scope=? AND path=?",
          )
          .get(scope, path);
        if (
          row &&
          row["source_cid"] === cid &&
          typeof row["entries"] === "string" &&
          row["digest"] === hash(row["entries"])
        ) {
          const entries: unknown = JSON.parse(row["entries"]);
          if (Array.isArray(entries) && row["count"] === entries.length)
            continue;
        }
        const entries = cid === null ? [] : await input.list(cid);
        const text = JSON.stringify(entries);
        replacements.push({
          path,
          cid,
          text,
          count: entries.length,
          digest: hash(text),
        });
      }
      const current = await input.pair(scope);
      if (current.root !== base.root || current.fence !== base.fence)
        throw new Error("DERIVED_SOURCE_CHANGED");
      db.exec("BEGIN IMMEDIATE");
      try {
        for (const { path, cid, text, count, digest } of replacements)
          db.prepare(
            `INSERT INTO partitions VALUES (?,?,?,?,?,?) ON CONFLICT(scope,path)
            DO UPDATE SET source_cid=excluded.source_cid,entries=excluded.entries,
              count=excluded.count,digest=excluded.digest`,
          ).run(scope, path, cid, text, count, digest);
        db.exec("COMMIT");
      } catch (error) {
        if (db.isTransaction) db.exec("ROLLBACK");
        throw error;
      }
    }
  } finally {
    db.close();
  }
}
