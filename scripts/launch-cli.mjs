import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { frames } from "../packages/silvermoon-cli/dist/frames.js";
import { strictJson, utf8 } from "../packages/silvermoon-cli/dist/inputs.js";
import {
  cidPattern,
  limits,
  pathKey,
} from "../packages/silvermoon-cli/dist/preset.js";
import { emptyDirectoryCar } from "../packages/runtime-daemon/dist/private-publisher.js";

const bin = fileURLToPath(
  new URL("../packages/silvermoon-cli/dist/bin.js", import.meta.url),
);
const ttl = 300_000;

/**
 * Trusted launch-side bridge. Each instance belongs to one daemon/Home.
 * Register authorizeSource with that daemon's publication config.
 */
export function createCliLauncher({
  home,
  privateContent,
  authorizeAttachment,
  report,
}) {
  const grants = new Map();
  const allows = (grant, source) =>
    grant.actor === "Assistant" &&
    source.kind === "cid" &&
    (grants.get(grant.principalId)?.get(source.cid) ?? 0) > Date.now();

  function launch({
    principal,
    token,
    argv,
    stdio = ["inherit", "inherit", "inherit"],
  }) {
    if (!principal || grants.has(principal))
      throw new Error("CLI_SOURCE_PRINCIPAL_IN_USE");
    if (argv.some((arg) => arg === "--home" || arg.startsWith("--home=")))
      throw new Error("CLI_SOURCE_HOME_OVERRIDE");
    const cids = new Map();
    grants.set(principal, cids);
    const child = spawn(process.execPath, [bin, ...argv], {
      windowsHide: true,
      stdio: [...stdio, "pipe"],
      env: {
        ...process.env,
        SILVERMOON_HOME: home,
        SILVERMOON_PRINCIPAL: principal,
        SILVERMOON_TOKEN: token,
        SILVERMOON_SOURCE_FD: "3",
      },
    });
    const socket = child.stdio[3];
    const wire = frames(socket);
    const leases = [];
    let expired = false;
    async function release() {
      clearTimeout(expiration);
      grants.delete(principal);
      const results = await Promise.allSettled(
        leases.splice(0).map((lease) => lease.release()),
      );
      if (results.some(({ status }) => status === "rejected"))
        report("SOURCE_RELEASE_FAILED");
    }
    const expiration = setTimeout(() => {
      expired = true;
      socket.destroy();
      void release();
    }, ttl).unref();
    child.once("error", () => {
      socket.destroy();
    });

    let active;
    let count = 0;
    let total = 0;
    let files = 0;
    let seq = 0;
    let retained = true;
    function check(test) {
      if (!test) throw new Error("SOURCE_FRAME_INVALID");
    }

    async function apply(frame) {
      if (frame.op === "begin") {
        check(
          !active &&
            ++count <= limits.maxOperations &&
            ["wiki", "role", "checker", "template"].includes(frame.kind) &&
            Array.isArray(frame.files) &&
            frame.files.length > 0,
        );
        const keys = new Set();
        const list = [];
        for (const { path, size } of frame.files) {
          check(
            typeof path === "string" &&
              path.length <= 2048 &&
              path.split("/").length <= limits.maxDepth &&
              Number.isSafeInteger(size) &&
              size >= 0 &&
              size <= limits.maxFileBytes,
          );
          const key = pathKey(path);
          check(
            !keys.has(key) &&
              !key.startsWith(".CHECKERS/") &&
              key !== ".CHECKERS",
          );
          keys.add(key);
          check(
            (total += size) <= limits.maxBytes + limits.maxManifestBytes &&
              ++files <= limits.maxFiles + limits.maxOperations,
          );
          list.push({ path, data: Buffer.alloc(size), used: 0 });
        }
        for (const key of keys) {
          const parts = key.split("/");
          while (parts.length > 1) {
            parts.pop();
            check(!keys.has(parts.join("/")));
          }
        }
        check(
          frame.kind === "wiki"
            ? keys.size === 1 && keys.has("DOCUMENT")
            : list.some(({ path }) => path === "asset.json"),
        );
        active = { kind: frame.kind, files: list, index: 0 };
        return null;
      }
      if (frame.op === "chunk") {
        check(
          active &&
            Number.isSafeInteger(frame.index) &&
            frame.index >= active.index &&
            typeof frame.bytes === "string" &&
            frame.bytes.length <= 87_384,
        );
        while (active.index < frame.index) {
          const item = active.files[active.index++];
          check(item && item.used === item.data.length);
        }
        const item = active.files[frame.index];
        const bytes = Buffer.from(frame.bytes, "base64");
        check(
          item &&
            bytes.length > 0 &&
            bytes.length <= 65_536 &&
            bytes.toString("base64") === frame.bytes &&
            item.used + bytes.length <= item.data.length,
        );
        bytes.copy(item.data, item.used);
        item.used += bytes.length;
        return null;
      }
      if (frame.op === "seal") {
        check(
          active &&
            active.files.every(({ data, used }) => data.length === used),
        );
        const seed = await privateContent.uploadCar(emptyDirectoryCar());
        const lease = await privateContent.createTemporaryRoot({
          cid: seed.cid,
          ttlMs: ttl,
        });
        leases.push(lease);
        let cid;
        if (active.kind === "wiki") {
          ({ cid } = await lease.client.uploadFile(active.files[0].data));
          await lease.client.content.commit({
            expectedHead: seed.cid,
            changes: [
              {
                path: "/document",
                cid,
                kind: "bind",
                expect: { kind: "absent" },
              },
            ],
          });
        } else {
          const changes = [];
          for (const { path, data } of active.files) {
            const { cid } = await lease.client.uploadFile(data);
            changes.push({
              path: `/${path}`,
              cid,
              kind: "bind",
              expect: { kind: "absent" },
            });
          }
          ({ headCid: cid } = await lease.client.content.commit({
            expectedHead: seed.cid,
            changes,
          }));
        }
        check(
          typeof cid === "string" && cidPattern.test(cid) && !socket.destroyed,
        );
        cids.set(cid, Date.now() + ttl);
        active = undefined;
        return { kind: "cid", cid };
      }
      if (frame.op === "attachment") {
        const { squadId, bundleCid, templateRef, source, files } = frame.input;
        check(
          cidPattern.test(bundleCid) &&
            source?.kind === "cid" &&
            cidPattern.test(source.cid) &&
            typeof templateRef === "string" &&
            templateRef.length <= 512 &&
            Array.isArray(files) &&
            files.length <= limits.maxFiles &&
            (await authorizeAttachment?.({
              principal,
              squadId,
              bundleCid,
              templateRef,
            })),
        );
        const [scope, encoded, frozen, extra] = templateRef
          .slice("template:".length)
          .split(".");
        check(
          templateRef.startsWith("template:") &&
            scope === squadId &&
            !extra &&
            cidPattern.test(frozen),
        );
        const id = Buffer.from(encoded, "base64url").toString("utf8");
        check(
          /^[A-Za-z0-9._-]{1,200}$/.test(id) &&
            id !== "." &&
            id !== ".." &&
            Buffer.from(id).toString("base64url") === encoded,
        );
        const base = `/templates/${id}`;
        const inspect = (path) =>
          privateContent.content.inspect({ target: { root: bundleCid, path } });
        const location = await inspect(base);
        check(
          location.rootCid === bundleCid &&
            location.cid === frozen &&
            location.node.kind === "directory",
        );
        const definition = await privateContent.downloadFile({
          target: { root: bundleCid, path: `${base}/asset.json` },
        });
        const chunks = [];
        let length = 0;
        try {
          check(
            definition.rootCid === bundleCid &&
              definition.status === 200 &&
              definition.contentLength <= limits.maxManifestBytes,
          );
          for await (const chunk of definition.stream) {
            check((length += chunk.length) <= definition.contentLength);
            chunks.push(chunk);
          }
          check(length === definition.contentLength);
        } finally {
          definition.stream.destroy();
        }
        const asset = strictJson(utf8(Buffer.concat(chunks, length)));
        check(
          asset?.kind === "template" &&
            asset.id === id &&
            Array.isArray(asset.files) &&
            asset.files.length === files.length,
        );
        const requested = new Map(files.map((file) => [file.path, file]));
        const matches = [];
        for (const file of asset.files) {
          check(
            typeof file.path === "string" &&
              requested.get(file.path)?.kind === "file" &&
              requested.get(file.path)?.size === file.size,
          );
          pathKey(file.path);
          const found = await inspect(`${base}/${file.path}`);
          check(found.rootCid === bundleCid && found.node.kind === "file");
          if (found.cid === source.cid) matches.push(file.path);
        }
        check(matches.length === 1);
        return matches[0];
      }
      if (frame.op === "release") {
        check(typeof frame.retain === "boolean");
        retained = frame.retain;
        if (!retained) await release();
        return null;
      }
      throw new Error("SOURCE_FRAME_INVALID");
    }
    const finished = (async () => {
      try {
        while (!socket.destroyed) {
          const frame = await wire.read();
          if (frame === null) break;
          check(frame?.seq === ++seq);
          const value = await apply(frame);
          await wire.write({ seq, ok: true, value });
          if (frame.op === "release") break;
        }
      } catch {
        if (!socket.destroyed) {
          report("SOURCE_BRIDGE_FAILED");
          try {
            await wire.write({ seq, ok: false });
          } catch {
            report("SOURCE_REPLY_FAILED");
          }
        }
      } finally {
        if (expired || !retained || !cids.size) await release();
        socket.destroy();
      }
    })();
    return { child, finished };
  }
  return {
    launch,
    authorizeSource(call, source) {
      return allows(call.grant, source);
    },
  };
}
