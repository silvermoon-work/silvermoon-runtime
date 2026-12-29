import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import { readCheckerInput } from "../src/checker-input.js";
import type { RootClient } from "../src/private-publisher.js";

const rootCid = "published-root";
const checkerDir = "/frozen/checkers/verify/checker-cid";
const artifactDir = "/tasks/task/stages/work/sub-12";
const source = {
  checker: { path: checkerDir.slice(1), cid: "checker-cid" },
  artifact: { path: artifactDir.slice(1), cid: "artifact-cid" },
};
const sha = (bytes: Uint8Array | string) =>
  createHash("sha256").update(bytes).digest("hex");

function fixture(returnedFileCid = "delivery-file", extra = false) {
  const wasm = Buffer.from([0, 97, 115, 109]);
  const delivery = Buffer.from("delivery\n");
  const asset = Buffer.from(
    JSON.stringify({
      key: "checker:verify",
      id: "verify",
      title: "Verify",
      kind: "checker",
      entry: "verify.wasm",
      parameters: [{ id: "strict", type: "boolean" }],
      files: [{ path: "verify.wasm", size: wasm.length }],
    }),
  );
  const root: RootClient = {
    content: {
      snapshot: async () => ({ headCid: "a-different-root", cursor: "" }),
      async inspect({ target: { path, root } }) {
        expect(root).toBe(rootCid);
        return {
          cid: path === checkerDir ? "checker-cid" : "artifact-cid",
          rootCid,
          node: { kind: "directory" },
        };
      },
      async list({ target: { path, root } }) {
        expect(root).toBe(rootCid);
        return {
          cid: path === checkerDir ? "checker-cid" : "artifact-cid",
          rootCid,
          entries:
            path === checkerDir
              ? [
                  { name: "asset.json", cid: "manifest", kind: "file" },
                  { name: "verify.wasm", cid: "module", kind: "file" },
                  ...(extra
                    ? [{ name: "secret", cid: "other", kind: "file" as const }]
                    : []),
                ]
              : [{ name: "result.md", cid: "delivery-file", kind: "file" }],
          next: null,
        };
      },
      probe: async () => ({ states: [] }),
      commit: async () => {
        throw new Error("read-only fixture");
      },
    },
    async downloadFile({ target: { path, root } }) {
      expect(root).toBe(rootCid);
      const { bytes, nodeCid } =
        path === `${checkerDir}/asset.json`
          ? { bytes: asset, nodeCid: "manifest" }
          : path === `${checkerDir}/verify.wasm`
            ? { bytes: wasm, nodeCid: "module" }
            : { bytes: delivery, nodeCid: returnedFileCid };
      return {
        rootCid,
        nodeCid,
        status: 200,
        contentLength: bytes.length,
        stream: Readable.from([bytes]),
      };
    },
    uploadFile: async () => {
      throw new Error("read-only fixture");
    },
    uploadCar: async () => {
      throw new Error("read-only fixture");
    },
    downloadCar: async () => {
      throw new Error("file reads only");
    },
  };
  return { root, wasm, delivery };
}

describe("frozen Checker input", () => {
  const signal = () => AbortSignal.timeout(1_000);

  it("binds bytes to one published root and converts the SDK manifest for the Checker", async () => {
    const { root, wasm, delivery } = fixture();
    const input = await readCheckerInput(root, rootCid, source, signal());
    expect(input.checker.map(({ path }) => path)).toEqual([
      "checker.json",
      "verify.wasm",
    ]);
    expect(JSON.parse(Buffer.from(input.checker[0]!.bytes).toString())).toEqual(
      {
        version: 1,
        entry: "verify.wasm",
        parameters: { strict: { type: "boolean", required: false } },
      },
    );
    expect(input.checker[1]?.digest).toBe(sha(wasm));
    expect(input.input[0]?.bytes).toEqual(delivery);
    expect(input.artifactDigest).toBe(
      sha(JSON.stringify([["result.md", sha(delivery)]])),
    );
  });

  it("rejects mismatched frozen CIDs and refuses files outside the declared Checker bundle", async () => {
    await expect(
      readCheckerInput(fixture("foreign").root, rootCid, source, signal()),
    ).rejects.toMatchObject({ code: "UNAVAILABLE" });
    await expect(
      readCheckerInput(
        fixture().root,
        rootCid,
        {
          ...source,
          artifact: { ...source.artifact, cid: "foreign-artifact" },
        },
        signal(),
      ),
    ).rejects.toMatchObject({ code: "UNAVAILABLE" });
    await expect(
      readCheckerInput(
        fixture(undefined, true).root,
        rootCid,
        source,
        signal(),
      ),
    ).rejects.toMatchObject({ code: "UNAVAILABLE" });
  });
});
