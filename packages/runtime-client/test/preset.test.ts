import { expect, it, vi } from "vitest";
import type { Request } from "@silvermoon-ai/runtime-protocol";
import {
  generation,
  squadId,
} from "../../runtime-protocol/test/fixtures/actions.js";
import {
  createClient,
  type PreparedAsset,
  type Preset,
  type Transport,
} from "../src/index.js";
import { failure, reply, transport } from "./support.js";

const limits = {
  maxFiles: 10,
  maxFileBytes: 200,
  maxBytes: 1000,
  maxOperations: 10,
  maxRequestBytes: 10000,
  maxDepth: 10,
};
const encode = (s: string) => new TextEncoder().encode(s);
const role = {
  kind: "role",
  key: "role:dev",
  id: "dev",
  title: "Dev",
  description: "",
  promptPath: "prompt.md",
  skills: [],
  files: [{ path: "prompt.md", size: 3 }],
} as const;
const template = {
  kind: "template",
  key: "template:workflow",
  id: "workflow",
  title: "Workflow",
  files: [],
  stages: [
    {
      stageId: "dev",
      proposer: role.key,
      contract: { text: "dev", attachments: [] },
      gates: [{ kind: "review", reviewer: "user" }],
    },
  ],
} as const;
function pack(path = "prompt.md"): Preset {
  return {
    manifest: { format: 1, entries: [template, role] },
    files: [{ key: role.key, path, kind: "file", read: () => [encode("dev")] }],
  };
}
const prepareSource = () => ({ kind: "cid" as const, cid: "content" });
const target = { kind: "new" as const, name: "Team", description: "" };

it("rewrites prepared definitions then submits one ordered no-overwrite batch", async () => {
  const rpc = vi.fn((req: Request) => {
    if (req.method === "squad.create")
      return reply(req, {
        generation,
        rev: 0,
        value: { id: squadId, name: "Team" },
      });
    expect(req.method).toBe("batch");
    expect(req.params).toEqual({
      squadId,
      mode: { kind: "write", generation },
      operations: [
        {
          method: "role.put",
          params: { id: "builder", source: prepareSource(), expectedRef: null },
        },
        {
          method: "template.put",
          params: {
            id: "workflow",
            source: prepareSource(),
            expectedRef: null,
          },
        },
      ],
    });
    return reply(req, {
      generation,
      bundleCid: "published",
      results: ["role:builder", "template:workflow"],
    });
  });
  const upload = vi.fn(prepareSource);
  const client = createClient({ transport: transport({ rpc }) });
  const result = await client.importPreset({
    target,
    limits,
    preset: pack(),
    idMap: { [role.key]: "builder" },
    prepareSource: upload,
  });
  expect(result.squadId).toBe(squadId);
  expect(upload).toHaveBeenNthCalledWith(
    2,
    expect.objectContaining({
      entry: expect.objectContaining({
        stages: [
          expect.objectContaining({
            proposer: "builder",
            contract: { text: "dev", attachments: [] },
          }),
        ],
      }),
    }),
    expect.anything(),
  );
  expect(rpc.mock.calls.map(([r]) => r.method)).toEqual([
    "squad.create",
    "batch",
  ]);
});

it("rejects unsafe file paths before upload or mutation and distinguishes retained squads", async () => {
  const rpc = vi.fn((req: Request) =>
    req.method === "squad.create"
      ? reply(req, { generation, rev: 0, value: { id: squadId, name: "Team" } })
      : failure(req, "FORBIDDEN"),
  );
  const upload = vi.fn(prepareSource);
  const client = createClient({ transport: transport({ rpc }) });
  await expect(
    client.importPreset({
      target,
      limits,
      preset: pack("../prompt.md"),
      prepareSource: upload,
    }),
  ).rejects.toMatchObject({ kind: "preset" });
  expect(rpc).not.toHaveBeenCalled();
  expect(upload).not.toHaveBeenCalled();
  await expect(
    client.importPreset({
      target,
      limits,
      preset: pack(),
      prepareSource: upload,
    }),
  ).rejects.toMatchObject({
    kind: "business",
    preset: { squadId, retainedEmptySquad: true },
  });
});

it("discovers a Wiki-only snapshot then reads only fixed pages and files", async () => {
  const calls: Request[] = [];
  const client = createClient({
    transport: transport({
      rpc: (req) => {
        calls.push(req);
        if (req.method !== "wiki.list") throw new Error("unexpected");
        return reply(req, {
          bundleCid: "pinned",
          generation,
          value: {
            items: [{ kind: "document", path: "hello.md", ref: "wiki:hello" }],
            next: req.params.snapshot.kind === "latest" ? "do-not-use" : null,
          },
        });
      },
      file: (req) => {
        calls.push(req);
        return {
          kind: "file",
          meta: {
            path: "hello.md",
            length: 3,
            size: 3,
            offset: 0,
            ref: "wiki:hello",
          },
          bytes: [encode("hey")],
          close: vi.fn(),
        };
      },
    }),
  });
  const publish = vi.fn();
  await client.exportPreset({
    squadId,
    selection: [{ kind: "wiki", path: "hello.md" }],
    limits,
    publish,
  });
  expect(calls.map((r) => r.params)).toEqual([
    {
      squadId,
      snapshot: { kind: "latest" },
      path: "",
      recursive: true,
      filter: [],
      page: { limit: 1, cursor: null },
    },
    {
      squadId,
      snapshot: { kind: "fixed", bundleCid: "pinned" },
      path: "",
      recursive: true,
      filter: [],
      page: { limit: 100, cursor: null },
    },
    {
      squadId,
      snapshot: { kind: "fixed", bundleCid: "pinned" },
      path: "hello.md",
      range: { kind: "all" },
    },
  ]);
  expect(publish).toHaveBeenCalledTimes(1);
});

it.each(["ok", "stale", "attachment", "dependency", "size"] as const)(
  "exports a historical checker closure without falling back (%s)",
  async (mode) => {
    const calls: Request[] = [];
    const wiki = [
      {
        kind: "document",
        path: "guide.md",
        ref: "wiki:guide",
        text: "Guide 原文",
      },
      {
        kind: "document",
        path: "notes/check.md",
        ref: "wiki:notes",
        text: "Notes 原文",
      },
    ] as const;
    const original = new Map([
      ["prompt.md", "Dev"],
      ["skill/SKILL.md", "How"],
      ["check.wasm", "Old"],
      ["contract.md", "Doc"],
    ]);
    const file = (path: string) => ({ kind: "file", path, size: 3 });
    const client = createClient({
      transport: transport({
        rpc: (req) => {
          calls.push(req);
          if (mode === "stale" && req.method === "role.list")
            return failure(req, "STALE");
          const { method, params } = req;
          const ext = (value: unknown) =>
            reply(req, { generation, bundleCid: "pinned", value });
          if (method === "wiki.list")
            return ext({
              items: wiki.map(({ kind, path, ref }) => ({ kind, path, ref })),
              next: null,
            });
          if (method === "template.list")
            return ext({
              items: [{ id: "workflow", title: "Workflow", ref: "template:1" }],
              next: null,
            });
          if (method === "role.list")
            return ext({
              items: [
                { id: "dev", title: "Dev", ref: "role:1" },
                { id: "private", title: "Unselected", ref: "role:private" },
              ],
              next: null,
            });
          if (method === "checker.list")
            return ext({
              items: [{ id: "check", title: "New", ref: "checker:new" }],
              next: null,
            });
          if (method === "role.get")
            return ext({
              id: "dev",
              title: "Dev",
              description: "",
              promptPath: "prompt.md",
              skills: [{ id: "howto", path: "skill/SKILL.md" }],
              files: [file("prompt.md"), file("skill/SKILL.md")],
            });
          if (method === "checker.get") {
            expect(params.ref).toBe("checker:historic");
            return ext({
              id: "check",
              title: "Old",
              entry: "check.wasm",
              parameters: [],
              files: [file("check.wasm")],
            });
          }
          if (method === "template.get")
            return ext({
              id: "workflow",
              title: "Workflow",
              files: [file("contract.md")],
              stages: [
                {
                  stageId: "dev",
                  proposer: "dev",
                  contract: {
                    text: "保留正文 role:dev / checker:check",
                    attachments: [{ kind: "cid", cid: "frozen-attachment" }],
                  },
                  gates: [
                    { kind: "review", reviewer: "dev" },
                    {
                      kind: "check",
                      checkerRef: "checker:historic",
                      params: { x: 1 },
                    },
                    ...(mode === "dependency"
                      ? [
                          {
                            kind: "dependency",
                            taskId: "other",
                            statuses: ["closed"],
                          },
                        ]
                      : []),
                  ],
                },
              ],
            });
          throw new Error("unexpected");
        },
        file: (req) => {
          calls.push(req);
          if (req.method === "wiki.get") {
            const { path } = req.params;
            const document = wiki.find((item) => item.path === path);
            if (!document) throw new Error("unexpected Wiki");
            const bytes = encode(document.text);
            return {
              kind: "file",
              meta: {
                path,
                offset: 0,
                size: bytes.length,
                length: bytes.length,
                ref: document.ref,
              },
              bytes: [bytes],
              close: vi.fn(),
            };
          }
          if (
            !(
              req.method === "role.get" ||
              req.method === "checker.get" ||
              req.method === "template.get"
            ) ||
            req.params.read.kind !== "file"
          )
            throw new Error("unexpected");
          const size = mode === "size" ? 2 : 3;
          const text = original.get(req.params.read.path);
          if (text === undefined) throw new Error("unexpected asset file");
          return {
            kind: "file",
            meta: { path: req.params.read.path, offset: 0, size, length: size },
            bytes: [mode === "size" ? new Uint8Array(size) : encode(text)],
            close: vi.fn(),
          };
        },
      }),
    });
    const publish = vi.fn<(preset: Preset) => void>();
    const exported = client.exportPreset({
      squadId,
      selection: [
        { kind: "template", id: "workflow" },
        ...(mode === "ok"
          ? wiki.map(({ path }) => ({ kind: "wiki" as const, path }))
          : []),
      ],
      limits,
      publish,
      resolveAttachment: ({ bundleCid, templateRef, source }) => {
        expect({ bundleCid, templateRef, source }).toEqual({
          bundleCid: "pinned",
          templateRef: "template:1",
          source: { kind: "cid", cid: "frozen-attachment" },
        });
        return mode === "attachment" ? "unlisted.md" : "contract.md";
      },
    });
    if (mode === "ok") {
      const result = await exported;
      expect(result.manifest.entries.map(({ key }) => key)).toEqual([
        "role:dev",
        "checker:check",
        "template:workflow",
        "wiki:guide.md",
        "wiki:notes/check.md",
      ]);
      expect(result.manifest.entries[2]).toMatchObject({
        stages: [
          {
            proposer: "role:dev",
            contract: { attachments: ["contract.md"] },
            gates: [
              { kind: "review", reviewer: "role:dev" },
              { kind: "check", checker: "checker:check", params: { x: 1 } },
            ],
          },
        ],
      });
      expect(publish).toHaveBeenCalledTimes(1);
      expect(
        calls.filter(({ method }) => method === "checker.get"),
      ).toHaveLength(2);
      const preset = publish.mock.calls[0]![0];
      const idMap = {
        "role:dev": "builder",
        "checker:check": "verify",
        "template:workflow": "delivery",
      };
      const prepare = vi.fn(({ entry }: PreparedAsset) => ({
        kind: "cid" as const,
        cid: entry.key,
      }));
      const expectedOps = [
        {
          method: "role.put",
          params: {
            id: "builder",
            source: { kind: "cid", cid: "role:dev" },
            expectedRef: null,
          },
        },
        {
          method: "checker.put",
          params: {
            id: "verify",
            source: { kind: "cid", cid: "checker:check" },
            expectedRef: null,
          },
        },
        {
          method: "template.put",
          params: {
            id: "delivery",
            source: { kind: "cid", cid: "template:workflow" },
            expectedRef: null,
          },
        },
        {
          method: "wiki.put",
          params: {
            path: "guide.md",
            source: { kind: "cid", cid: "wiki:guide.md" },
            expectedRef: null,
          },
        },
        {
          method: "wiki.put",
          params: {
            path: "notes/check.md",
            source: { kind: "cid", cid: "wiki:notes/check.md" },
            expectedRef: null,
          },
        },
      ];
      const write = vi.fn((req: Request) =>
        reply(req, {
          generation,
          bundleCid: "imported",
          results: [
            "role:builder",
            "checker:verify",
            "template:delivery",
            "wiki:guide",
            "wiki:notes",
          ],
        }),
      );
      const into = (rpc: Transport["rpc"]) =>
        createClient({ transport: transport({ rpc }) }).importPreset({
          target: { kind: "existing", squadId, generation },
          limits,
          preset,
          idMap,
          prepareSource: prepare,
        });
      await expect(into(write)).resolves.toMatchObject({
        squadId,
        mapping: idMap,
      });
      expect(write.mock.calls.map(([r]) => [r.method, r.params])).toEqual([
        [
          "batch",
          {
            squadId,
            mode: { kind: "write", generation },
            operations: expectedOps,
          },
        ],
      ]);
      const [
        roleSource,
        checkerSource,
        templateSource,
        guideSource,
        notesSource,
      ] = prepare.mock.calls.map(([asset]) => asset);
      expect(prepare).toHaveBeenCalledTimes(5);
      expect(roleSource).toMatchObject({
        entry: {
          id: "builder",
          promptPath: "prompt.md",
          skills: [{ id: "howto", path: "skill/SKILL.md" }],
        },
        files: new Map([
          ["prompt.md", encode("Dev")],
          ["skill/SKILL.md", encode("How")],
        ]),
      });
      expect(checkerSource).toMatchObject({
        entry: { id: "verify", title: "Old", entry: "check.wasm" },
        files: new Map([["check.wasm", encode("Old")]]),
      });
      expect(templateSource).toMatchObject({
        entry: {
          id: "delivery",
          stages: [
            {
              stageId: "dev",
              proposer: "builder",
              contract: {
                text: "保留正文 role:dev / checker:check",
                attachments: ["contract.md"],
              },
              gates: [
                { kind: "review", reviewer: "builder" },
                { kind: "check", checker: "verify", params: { x: 1 } },
              ],
            },
          ],
        },
        files: new Map([["contract.md", encode("Doc")]]),
      });
      expect(guideSource).toMatchObject({
        entry: { path: "guide.md" },
        files: new Map([["document", encode("Guide 原文")]]),
      });
      expect(notesSource).toMatchObject({
        entry: { path: "notes/check.md" },
        files: new Map([["document", encode("Notes 原文")]]),
      });

      const wikiConflict = vi.fn((req: Request) => {
        const { error, ...envelope } = failure(req, "STALE");
        return {
          ...envelope,
          error: {
            ...error,
            data: { ...error.data, details: { index: 4, code: "STALE" } },
          },
        };
      });
      await expect(into(wikiConflict)).rejects.toMatchObject({
        commit: "rejected",
        rpc: { data: { code: "STALE", details: { index: 4, code: "STALE" } } },
        preset: { squadId, entry: "wiki:notes/check.md" },
      });
      expect(
        wikiConflict.mock.calls.map(([r]) => [r.method, r.params]),
      ).toEqual([
        [
          "batch",
          {
            squadId,
            mode: { kind: "write", generation },
            operations: expectedOps,
          },
        ],
      ]);
    } else {
      await expect(exported).rejects.toMatchObject({
        kind: mode === "stale" ? "business" : "preset",
      });
      expect(publish).not.toHaveBeenCalled();
    }
    expect(
      calls.filter(({ method }) => method === "checker.list"),
    ).toHaveLength(0);
    expect(
      calls.map(({ params }) =>
        "snapshot" in params ? params.snapshot : undefined,
      ),
    ).toEqual([
      { kind: "latest" },
      ...Array.from({ length: calls.length - 1 }, () => ({
        kind: "fixed",
        bundleCid: "pinned",
      })),
    ]);
  },
);

it("keeps batch position and ambiguity distinct, without repeating a new squad or upload", async () => {
  const upload = vi.fn(prepareSource);
  const rpc = vi.fn((req: Request) => {
    if (req.method === "squad.create")
      return reply(req, {
        generation,
        rev: 0,
        value: { id: squadId, name: "Team" },
      });

    return failure(req, "COMMIT_UNKNOWN");
  });
  const client = createClient({ transport: transport({ rpc }) });
  await expect(
    client.importPreset({
      target,
      limits,
      preset: pack(),
      prepareSource: upload,
    }),
  ).rejects.toMatchObject({
    kind: "business",
    commit: "unknown",
    preset: { squadId },
  });
  expect(rpc.mock.calls.map(([r]) => r.method)).toEqual([
    "squad.create",
    "batch",
  ]);
  expect(upload).toHaveBeenCalledTimes(2);
  const denied = createClient({
    transport: transport({
      rpc: (req) => {
        const error = failure(req, "STALE");
        return {
          ...error,
          error: {
            ...error.error,
            data: { ...error.error.data, details: { index: 1, code: "STALE" } },
          },
        };
      },
    }),
  });
  await expect(
    denied.importPreset({
      target: { kind: "existing", squadId, generation },
      limits,
      preset: pack(),
      prepareSource,
    }),
  ).rejects.toMatchObject({
    rpc: { data: { details: { index: 1, code: "STALE" } } },
    preset: { squadId, entry: "template:workflow" },
  });
});

it("reports an ambiguous squad creation by request ID without inventing a squad or sending a batch", async () => {
  const rpc = vi.fn((req: Request) => failure(req, "COMMIT_UNKNOWN"));
  const client = createClient({ transport: transport({ rpc }) });
  const result = await client
    .importPreset({ target, limits, preset: pack(), prepareSource })
    .catch((error: unknown) => error);
  expect(result).toMatchObject({
    method: "squad.create",
    id: rpc.mock.calls[0]![0].id,
    kind: "business",
    commit: "unknown",
    rpc: { data: { code: "COMMIT_UNKNOWN" } },
  });
  expect(result).not.toHaveProperty("preset");
  expect(rpc.mock.calls.map(([r]) => r.method)).toEqual(["squad.create"]);
});

it("rejects malformed or over-budget inputs before the first business write", async () => {
  const rpc = vi.fn();
  const upload = vi.fn(prepareSource);
  const client = createClient({ transport: transport({ rpc }) });
  const start = { target, limits, prepareSource: upload };
  const test = (preset: Preset) => client.importPreset({ ...start, preset });
  const good = pack();
  for (const [preset, kind] of [
    [{ ...good, files: [{ ...good.files[0]!, kind: "link" }] }, "preset"],
    [{ ...good, files: [] }, "preset"],
    [
      {
        ...good,
        files: [{ ...good.files[0]!, read: () => [encode("too long")] }],
      },
      "preset",
    ],
    [
      {
        ...good,
        manifest: {
          format: 1,
          entries: [
            {
              ...role,
              files: [
                { path: "prompt.md", size: 3 },
                { path: "PROMPT.md", size: 3 },
              ],
            },
          ],
        },
      },
      "preset",
    ],
    [{ ...good, manifest: { format: 1, entries: [template] } }, "preset"],
    [
      {
        ...good,
        manifest: {
          format: 1,
          entries: [
            role,
            {
              ...template,
              stages: [{ ...template.stages[0], proposer: template.key }],
            },
          ],
        },
      },
      "preset",
    ],
  ] as const) {
    await expect(test(preset)).rejects.toMatchObject({ kind });
  }
  await expect(
    client.importPreset({
      ...start,
      preset: good,
      idMap: { [role.key]: "user" },
    }),
  ).rejects.toMatchObject({ kind: "preset" });
  await expect(
    client.importPreset({
      ...start,
      preset: good,
      limits: { ...limits, maxOperations: 1 },
    }),
  ).rejects.toMatchObject({ kind: "limit" });
  expect(rpc).not.toHaveBeenCalled();
  expect(upload).not.toHaveBeenCalled();
});

it("keeps prepared sources inert and rejects a failed or oversized upload before building a squad", async () => {
  const rpc = vi.fn();
  const client = createClient({ transport: transport({ rpc }) });
  const options = { target, limits, preset: pack() };
  await expect(
    client.importPreset({
      ...options,
      prepareSource(asset) {
        if (asset.entry.kind === "role")
          expect(asset.files.get("prompt.md")).toEqual(encode("dev"));
        throw new Error("storage unavailable");
      },
    }),
  ).rejects.toMatchObject({
    kind: "preset",
    message: "Cannot prepare Preset entry role:dev",
  });
  await expect(
    client.importPreset({
      ...options,
      prepareSource: () => ({ kind: "ipab", path: "C:\\storage" }),
    }),
  ).rejects.toMatchObject({ kind: "input" });
  await expect(
    client.importPreset({
      ...options,
      limits: { ...limits, maxRequestBytes: 600 },
      prepareSource: () => ({ kind: "cid", cid: "x".repeat(500) }),
    }),
  ).rejects.toMatchObject({ kind: "limit" });
  expect(rpc).not.toHaveBeenCalled();
});

it("accounts for the adapter's CID bound before staging any source", async () => {
  const rpc = vi.fn();
  const prepare = vi.fn(prepareSource);
  const client = createClient({ transport: transport({ rpc }) });
  const options = {
    target,
    limits: { ...limits, maxRequestBytes: 600 },
    prepareSource: prepare,
    preset: pack(),
  };
  await expect(
    client.importPreset({
      ...options,
      maxSourceCidLength: 128,
    }),
  ).rejects.toMatchObject({ kind: "limit" });
  expect(prepare).not.toHaveBeenCalled();
  await expect(
    client.importPreset({
      ...options,
      maxSourceCidLength: 1,
    }),
  ).rejects.toMatchObject({ kind: "input" });
  expect(prepare).toHaveBeenCalledTimes(1);
  expect(rpc).not.toHaveBeenCalled();
});

it("rejects Wiki destinations that collide as a file and directory", async () => {
  const rpc = vi.fn();
  const prepare = vi.fn(prepareSource);
  const client = createClient({ transport: transport({ rpc }) });
  const entries = ["Doc", "doc/child.md"].map((path) => ({
    kind: "wiki",
    key: `wiki:${path}`,
    path,
    document: "document",
    files: [{ path: "document", size: 0 }],
  }));
  const files = entries.map((entry) => ({
    key: entry.key,
    path: "document",
    kind: "file" as const,
    read: () => [],
  }));
  await expect(
    client.importPreset({
      target,
      limits,
      prepareSource: prepare,
      preset: { manifest: { format: 1, entries }, files },
    }),
  ).rejects.toMatchObject({
    kind: "preset",
    message: expect.stringContaining("File/directory collision"),
  });
  expect(prepare).not.toHaveBeenCalled();
  expect(rpc).not.toHaveBeenCalled();
});
