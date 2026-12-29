import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import type { Params } from "@silvermoon-ai/runtime-protocol";
import type { RuntimeClient } from "./client.js";
import { abortable, cancelled, ClientError } from "./errors.js";
import {
  emptySignal,
  limit,
  placeholderId,
  plan,
  readBytes,
} from "./preset-model.js";
import type {
  PreparedAsset,
  Preset,
  PresetEntry,
  PresetLimits,
} from "./preset-model.js";

type Source = Params<"role.put">["source"];
type Batch = Params<"batch"> & { mode: { kind: "write"; generation: string } };
export type ImportOptions = {
  target:
    | ({ kind: "existing" } & Pick<
        Params<"role.put">,
        "squadId" | "generation"
      >)
    | ({ kind: "new" } & Params<"squad.create">);
  preset: Preset;
  limits: PresetLimits;
  idMap?: Readonly<Record<string, string>>;
  signal?: AbortSignal;
  prepareSource(
    asset: PreparedAsset,
    signal: AbortSignal,
  ): Source | Promise<Source>;
};

function operation(
  entry: PresetEntry,
  source: Source,
): Batch["operations"][number] {
  if (entry.kind === "wiki")
    return {
      method: "wiki.put",
      params: { path: entry.path, source, expectedRef: null },
    };
  return {
    method: `${entry.kind}.put`,
    params: { id: entry.id, source, expectedRef: null },
  };
}

function preflight<M extends "batch" | "squad.create">(
  method: M,
  params: Params<M>,
  maxBytes: number,
) {
  const checked = checkRequest({
    jsonrpc: "2.0",
    id: placeholderId,
    method,
    params,
  });
  if (!checked.ok)
    throw new ClientError("input", "Invalid Preset write request", {
      issue: checked.issue,
    });
  if (new TextEncoder().encode(JSON.stringify(checked.value)).length > maxBytes)
    throw limit("Preset write request budget exceeded");
}

export async function importPreset(
  client: RuntimeClient,
  options: ImportOptions,
  clientBytes = Infinity,
) {
  const {
    preset,
    idMap = {},
    limits,
    prepareSource,
    signal = emptySignal,
  } = options;
  const target = { ...options.target };
  const maxBytes = Math.min(limits.maxRequestBytes, clientBytes);
  cancelled(signal);
  const { rewritten, mapping, inventory, expected } = plan(
    preset,
    idMap,
    limits,
  );
  let squadId = target.kind === "existing" ? target.squadId : placeholderId;
  let generation =
    target.kind === "existing" ? target.generation : placeholderId;
  const create =
    target.kind === "new"
      ? { name: target.name, description: target.description }
      : null;
  if (create) preflight("squad.create", create, maxBytes);
  const batch = (operations: Batch["operations"]): Batch => ({
    squadId,
    mode: { kind: "write", generation },
    operations,
  });
  preflight(
    "batch",
    batch(
      rewritten.map((entry) => operation(entry, { kind: "cid", cid: "x" })),
    ),
    maxBytes,
  );
  const uploads: PreparedAsset[] = [];
  for (const entry of rewritten) {
    const files = new Map<string, Uint8Array>();
    try {
      for (const [path, size] of expected.get(entry.key)!) {
        cancelled(signal);
        files.set(
          path,
          await readBytes(
            inventory.get(entry.key)!.get(path)!.read(signal),
            size,
            signal,
          ),
        );
      }
    } catch (cause) {
      if (cause instanceof ClientError) throw cause;
      throw new ClientError("preset", `Cannot read Preset entry ${entry.key}`, {
        cause,
      });
    }
    uploads.push({ entry, files });
  }
  const operations: Batch["operations"] = [];
  for (const asset of uploads) {
    const { entry } = asset;
    const source = await abortable(signal, () =>
      prepareSource(
        { entry: structuredClone(entry), files: asset.files },
        signal,
      ),
    ).catch((cause: unknown) => {
      if (cause instanceof ClientError) throw cause;
      throw new ClientError(
        "preset",
        `Cannot prepare Preset entry ${entry.key}`,
        { cause },
      );
    });
    const checked = checkRequest({
      jsonrpc: "2.0",
      id: placeholderId,
      method: "batch",
      params: batch([operation(entry, source)]),
    });
    if (!checked.ok || checked.value.method !== "batch")
      throw new ClientError(
        "input",
        "Invalid prepared Preset source",
        checked.ok ? {} : { issue: checked.issue },
      );
    operations.push(checked.value.params.operations[0]!);
  }
  preflight("batch", batch(operations), maxBytes);
  let created = false;
  if (create) {
    const result = await client.call("squad.create", create, { signal });
    squadId = result.value.id;
    generation = result.generation;
    created = true;
  }
  try {
    const result = await client.call("batch", batch(operations), { signal });
    return { squadId, mapping, result };
  } catch (cause) {
    const error =
      cause instanceof ClientError
        ? cause
        : new ClientError("preset", "Preset batch failed", { cause });
    const details =
      error.rpc && "data" in error.rpc ? error.rpc.data.details : undefined;
    const failed =
      details && "index" in details ? rewritten[details.index]?.key : undefined;
    Object.defineProperty(error, "preset", {
      value: {
        squadId,
        ...(created &&
        (error.commit === "rejected" || error.commit === "not-sent")
          ? { retainedEmptySquad: true }
          : {}),
        ...(failed === undefined ? {} : { entry: failed }),
      },
    });
    throw error;
  }
}
