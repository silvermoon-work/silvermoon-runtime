import { randomUUID } from "node:crypto";
import { lstat, open, readFile, readdir, unlink } from "node:fs/promises";
import { join } from "node:path";
import { canonical } from "./gateway.js";
import { errorCode } from "./home.js";
import { decodeBinding, type OpenIntent } from "./managed-host.js";
import { bindingEvidence, readFactStore } from "./publication-store.js";
import { BusinessError, record } from "./rpc.js";

const intentName = "publication-init.json";

async function readIntent(home: string, homeId: string): Promise<string> {
  const path = join(home, intentName);
  const stat = await lstat(path);
  if (
    !stat.isFile() ||
    stat.nlink !== 1 ||
    stat.size > 512 ||
    (process.platform !== "win32" &&
      (stat.uid !== process.geteuid?.() || (stat.mode & 0o077) !== 0))
  )
    throw new BusinessError("UNAVAILABLE");
  const value: unknown = JSON.parse(await readFile(path, "utf8"));
  if (
    !record(value) ||
    Object.keys(value).length !== 2 ||
    value.homeId !== homeId ||
    typeof value.initId !== "string" ||
    !/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(
      value.initId,
    )
  )
    throw new BusinessError("UNAVAILABLE");
  return value.initId;
}

export async function publicationIntent(input: {
  home: string;
  homeId: string;
  initialize?: boolean;
  recoverInitialization?: boolean;
}) {
  const { home, homeId, initialize, recoverInitialization } = input;
  if (
    (initialize !== undefined && typeof initialize !== "boolean") ||
    (recoverInitialization !== undefined &&
      typeof recoverInitialization !== "boolean") ||
    (recoverInitialization === true && initialize !== true)
  )
    throw new BusinessError("UNAVAILABLE");
  if (initialize !== true) {
    const saved = readFactStore(home, (db, encoded, fileId) => ({
      encoded,
      fileId,
      expected: decodeBinding(encoded, homeId),
      ...bindingEvidence(db),
    }));
    const pending = await readIntent(home, homeId).catch((error: unknown) => {
      if (errorCode(error) !== "ENOENT") throw error;
      return null;
    });
    const intent = {
      kind: "resume",
      expected: saved.expected,
    } satisfies OpenIntent;
    return {
      intent,
      saved,
      clear: () =>
        pending === null ? undefined : unlink(join(home, intentName)),
    };
  }
  const names = await readdir(home);
  if (
    names.some(
      (name) =>
        name !== "run" &&
        name !== "adapters.json" &&
        !(recoverInitialization === true && name === intentName),
    )
  )
    throw new BusinessError("UNAVAILABLE");
  const path = join(home, intentName);
  let initId: string;
  if (recoverInitialization === true) {
    initId = await readIntent(home, homeId);
  } else {
    initId = randomUUID();
    const handle = await open(path, "wx", 0o600);
    try {
      await handle.writeFile(canonical({ homeId, initId }) + "\n", "utf8");
      await handle.sync();
    } finally {
      await handle.close();
    }
    if (process.platform !== "win32") {
      const directory = await open(home, "r");
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
    }
  }
  const intent = { kind: "initialize", homeId, initId } satisfies OpenIntent;
  return { intent, saved: undefined, clear: () => unlink(path) };
}
