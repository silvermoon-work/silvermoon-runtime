import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { publicationKernel } from "../packages/runtime-daemon/dist/index.js";

export async function publicationKernelOptions(ipab) {
  if (process.platform !== "linux" && process.platform !== "win32") return {};
  const { resolveKernelBinaryPath } = await import(
    pathToFileURL(
      join(
        ipab,
        "packages",
        "host",
        "node_modules",
        "@ipab",
        "kernel",
        "dist",
        "index.js",
      ),
    ).href
  );
  return publicationKernel(resolveKernelBinaryPath({ env: process.env }));
}
