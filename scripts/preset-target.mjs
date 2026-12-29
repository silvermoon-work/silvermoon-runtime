import assert from "node:assert/strict";
import { createClient } from "@silvermoon-ai/runtime-client";

const squadId = "01952cb3-4270-7fc2-8daa-45c5db338940";
const generation = "01952cb3-4271-7fc2-8daa-45c5db338941";
const counts = { reads: 0, uploads: 0, calls: 0 };
const client = createClient({
  transport: {
    binding: { home: "fixture", principal: "assistant", dispatch: null },
    rpc(request) {
      counts.calls++;
      assert.equal(request.method, "batch");
      return {
        jsonrpc: "2.0",
        id: request.id,
        result: {
          generation: request.params.mode.generation,
          bundleCid: "published",
          results: ["wiki:doc"],
        },
      };
    },
    file() {
      throw new Error("unexpected file request");
    },
    subscribe() {
      throw new Error("unexpected subscription");
    },
  },
});
const inputs = {
  limits: {
    maxFiles: 10,
    maxFileBytes: 200,
    maxBytes: 1000,
    maxOperations: 10,
    maxRequestBytes: 10000,
    maxDepth: 10,
  },
  preset: {
    manifest: {
      format: 1,
      entries: [
        {
          kind: "wiki",
          key: "wiki:doc",
          path: "doc",
          document: "document",
          files: [{ path: "document", size: 0 }],
        },
      ],
    },
    files: [
      {
        kind: "file",
        key: "wiki:doc",
        path: "document",
        read() {
          counts.reads++;
          return [];
        },
      },
    ],
  },
  prepareSource() {
    counts.uploads++;
    return { kind: "cid", cid: "content" };
  },
};

for (const options of [
  {},
  ...[
    {},
    null,
    { kind: "unknown", squadId, generation },
    { kind: "existing", squadId },
    { kind: "existing", squadId: "not-an-id", generation },
    {
      kind: "existing",
      squadId,
      generation,
      name: "wrong branch",
      description: "",
    },
    { kind: "new", squadId, generation },
    { kind: "new", name: "Team" },
    { kind: "new", name: "Team", description: "", squadId },
  ].map((target) => ({ target })),
]) {
  const before = { ...counts };
  await assert.rejects(client.importPreset({ ...inputs, ...options }), {
    kind: "input",
  });
  assert.deepEqual(counts, before);
}
