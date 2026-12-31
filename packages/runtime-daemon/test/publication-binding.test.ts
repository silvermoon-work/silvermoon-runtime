import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { expect, test } from "vitest";
import { openFactStore } from "../src/publication-store.js";

test("R1 rejects a foreign fact store before changing its journal mode", async () => {
  const home = await mkdtemp(join(tmpdir(), "sm-foreign-facts-"));
  const filename = join(home, "runtime.sqlite");
  try {
    openFactStore(home, "original-binding", true).close();
    {
      using db = new DatabaseSync(filename);
      db.exec("PRAGMA journal_mode=DELETE");
    }
    const before = await readFile(filename);

    expect(() => openFactStore(home, "foreign-binding", false)).toThrow(
      "FACT_SCHEMA_OR_BINDING_INVALID",
    );
    expect(await readFile(filename)).toEqual(before);
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});
