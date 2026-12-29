import { safePath } from "./application-content.js";
import type { Grant } from "./gateway.js";
import type { RootClient } from "./private-publisher.js";
import { BusinessError, record } from "./rpc.js";

export const stagingTool = {
  name: "ipab.stage.put",
  description:
    "Write a file to this dispatch's private IPAB draft and return its current delivery Source.",
  inputSchema: {
    type: "object",
    properties: {
      path: { type: "string" },
      base64: { type: "string" },
    },
    required: ["path", "base64"],
    additionalProperties: false,
  },
};

export interface WorkerDraft {
  client: RootClient;
  candidate(): Promise<string>;
  release(): Promise<void>;
}

export async function writeStagedFile(
  draft: WorkerDraft,
  grant: Grant,
  signal: AbortSignal,
  args: unknown,
) {
  if (
    !record(args) ||
    Object.keys(args).length !== 2 ||
    typeof args["path"] !== "string" ||
    typeof args["base64"] !== "string" ||
    args["base64"].length > 128 * 1024
  )
    throw new BusinessError("INVALID_ARGUMENT");
  const path = `/${safePath(args["path"])}`;
  const bytes = Buffer.from(args["base64"], "base64");
  if (bytes.toString("base64") !== args["base64"])
    throw new BusinessError("INVALID_ARGUMENT");
  const active = AbortSignal.any([signal, grant.signal]);
  active.throwIfAborted();
  const head = await draft.candidate();
  const uploaded = await draft.client.uploadFile(bytes);
  active.throwIfAborted();
  const receipt = await draft.client.content.commit({
    expectedHead: head,
    changes: [
      { path, kind: "bind", cid: uploaded.cid, expect: { kind: "any" } },
    ],
  });
  active.throwIfAborted();
  return { kind: "cid", cid: receipt.headCid };
}
