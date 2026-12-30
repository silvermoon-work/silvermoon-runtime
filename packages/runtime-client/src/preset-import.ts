import { actions, checkRequest } from "@silvermoon-ai/runtime-protocol";
import type { Params } from "@silvermoon-ai/runtime-protocol";
import { z } from "zod";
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
const { squadId, generation } = actions["role.put"].params.shape;
const targetSchema = z.discriminatedUnion("kind", [
  z.strictObject({ kind: z.literal("existing"), squadId, generation }),
  actions["squad.create"].params.extend({ kind: z.literal("new") }),
]);

function readTarget(input: unknown) {
  const invalid = () =>
    new ClientError("input", "Invalid Preset import target");
  if (!input || typeof input !== "object" || Array.isArray(input))
    throw invalid();
  const prototype: unknown = Object.getPrototypeOf(input);
  if (prototype !== Object.prototype && prototype !== null) throw invalid();
  for (const key of Reflect.ownKeys(input)) {
    const descriptor = Object.getOwnPropertyDescriptor(input, key);
    if (
      typeof key !== "string" ||
      !descriptor?.enumerable ||
      !Object.hasOwn(descriptor, "value") ||
      typeof descriptor.value !== "string"
    )
      throw invalid();
  }
  const parsed = targetSchema.safeParse(input);
  if (!parsed.success) throw invalid();
  return parsed.data;
}

export type ImportOptions = {
  target: z.output<typeof targetSchema>;
  preset: Preset;
  limits: PresetLimits;
  idMap?: Readonly<Record<string, string>>;
  /** Upper bound for an adapter that always returns ASCII alphanumeric CID sources. */
  maxSourceCidLength?: number;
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
    maxSourceCidLength,
    signal = emptySignal,
  } = options;
  const target = readTarget(options.target);
  const maxBytes = Math.min(limits.maxRequestBytes, clientBytes);
  cancelled(signal);
  const { rewritten, mapping, inventory, expected } = plan(
    preset,
    idMap,
    limits,
  );
  type Route = Pick<Params<"role.put">, "squadId" | "generation">;
  const validationRoute: Route =
    target.kind === "existing"
      ? target
      : { squadId: placeholderId, generation: placeholderId };
  const create =
    target.kind === "new"
      ? { name: target.name, description: target.description }
      : null;
  if (create) preflight("squad.create", create, maxBytes);
  if (
    maxSourceCidLength !== undefined &&
    (!Number.isSafeInteger(maxSourceCidLength) ||
      maxSourceCidLength < 1 ||
      maxSourceCidLength > maxBytes)
  )
    throw limit("Invalid Preset source CID budget");
  const batch = (route: Route, operations: Batch["operations"]): Batch => ({
    squadId: route.squadId,
    mode: { kind: "write", generation: route.generation },
    operations,
  });
  preflight(
    "batch",
    batch(
      validationRoute,
      rewritten.map((entry) =>
        operation(entry, {
          kind: "cid",
          cid: "x".repeat(maxSourceCidLength ?? 1),
        }),
      ),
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
    if (
      maxSourceCidLength !== undefined &&
      (source.kind !== "cid" ||
        source.cid.length > maxSourceCidLength ||
        !/^[a-zA-Z0-9]+$/.test(source.cid))
    )
      throw new ClientError("input", "Prepared source violates its CID budget");
    const checked = checkRequest({
      jsonrpc: "2.0",
      id: placeholderId,
      method: "batch",
      params: batch(validationRoute, [operation(entry, source)]),
    });
    if (!checked.ok || checked.value.method !== "batch")
      throw new ClientError(
        "input",
        "Invalid prepared Preset source",
        checked.ok ? {} : { issue: checked.issue },
      );
    operations.push(checked.value.params.operations[0]!);
  }
  preflight("batch", batch(validationRoute, operations), maxBytes);
  const route: Route =
    target.kind === "existing"
      ? target
      : await client
          .call(
            "squad.create",
            { name: target.name, description: target.description },
            { signal },
          )
          .then((result) => ({
            squadId: result.value.id,
            generation: result.generation,
          }));
  const { squadId } = route;
  try {
    const result = await client.call("batch", batch(route, operations), {
      signal,
    });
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
        ...(target.kind === "new" &&
        (error.commit === "rejected" || error.commit === "not-sent")
          ? { retainedEmptySquad: true }
          : {}),
        ...(failed === undefined ? {} : { entry: failed }),
      },
    });
    throw error;
  }
}
