import {
  access,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  realpath,
  rm,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type {
  ExportOptions,
  RuntimeClient,
} from "@silvermoon-ai/runtime-client";
import { expect, it } from "vitest";
import { presetExport } from "../src/preset.js";

it.each([
  "read failure",
  "write failure",
  "cancel during stream",
  "late empty target",
  "cancel after publication",
] as const)("keeps directory publication atomic: %s", async (fault) => {
  const root = await mkdtemp(join(await realpath(tmpdir()), "sm-cli-preset-"));
  const target = join(root, "export");
  const controller = new AbortController();
  const key = "wiki:readme.md";
  let read = false;
  const client: Pick<RuntimeClient, "exportPreset"> = {
    async exportPreset({ publish }: ExportOptions) {
      const manifest = {
        format: 1 as const,
        entries: [
          {
            key,
            kind: "wiki" as const,
            path: "readme.md",
            document: "document",
            files: [{ path: "document", size: 2 }],
          },
        ],
      };
      await publish(
        {
          manifest,
          files: [
            {
              key,
              kind: "file",
              path: "document",
              async *read() {
                read = true;
                yield Buffer.from("a");
                if (fault === "read failure") throw new Error("read failed");
                if (fault === "cancel during stream") controller.abort();
                if (fault === "late empty target") await mkdir(target);
                if (fault === "write failure") {
                  const [staging] = await readdir(root);
                  if (!staging) throw new Error("Missing staging directory");
                  await mkdir(join(root, staging, "manifest.json"));
                }
                yield Buffer.from("b");
              },
            },
          ],
        },
        controller.signal,
      );
      if (fault === "cancel after publication") controller.abort();
      return { bundleCid: "bundle", generation: "generation", manifest };
    },
  };
  try {
    const publish = presetExport(
      client,
      "squad",
      [{ kind: "wiki", path: "readme.md" }],
      target,
      () => {
        throw new Error("Unexpected attachment");
      },
      controller.signal,
    );
    if (fault === "cancel after publication") {
      await expect(publish).resolves.toMatchObject({ summary: { wiki: 1 } });
      expect(await readdir(root)).toEqual(["export"]);
      expect(await readdir(target)).toEqual(["entries", "manifest.json"]);
      expect(
        await readFile(join(target, "entries", "0", "document"), "utf8"),
      ).toBe("ab");
      return;
    }
    await expect(publish).rejects.toMatchObject({
      kind: fault === "cancel during stream" ? "cancelled" : "transport",
    });
    expect(read).toBe(true);
    if (fault === "late empty target") {
      expect(await readdir(root)).toEqual(["export"]);
      expect(await readdir(target)).toEqual([]);
    } else {
      await expect(access(target)).rejects.toMatchObject({ code: "ENOENT" });
      expect(await readdir(root)).toEqual([]);
    }
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
