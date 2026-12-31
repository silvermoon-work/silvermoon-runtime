// Manual characterization against the workflow's pinned IPAB and Core.
import assert from "node:assert/strict";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { realFactory } from "./real.mjs";

const corePath = process.env.SM_CORE;
assert.ok(
  corePath,
  "SM_CORE must point to the workflow's built pinned checkout",
);
const { abiVersion, SilvermoonCore } = await import(
  pathToFileURL(join(corePath, "packages", "core", "dist", "index.js")).href
);
assert.equal(abiVersion, "0.2.0");
const fixture = await (await realFactory())();
try {
  const { root } = fixture;
  const draft = await root.createTemporaryRoot({ cid: null, ttlMs: 300_000 });
  const { headCid: cid } = await draft.client.content.snapshot();
  const empty = await draft.client.downloadCar({
    target: { root: cid, path: "/" },
  });
  const emptyDirectory = {
    root: cid,
    carHex: Buffer.concat(await empty.stream.toArray()).toString("hex"),
  };
  const generation = "019cf522-b000-7000-8000-000000000001";
  const manifest = await draft.client.uploadFile(
    Buffer.from(
      JSON.stringify({ generation, rev: 0, name: "R3 seed", description: "" }),
    ),
  );
  await draft.client.content.commit({
    expectedHead: cid,
    changes: [
      {
        path: "/squad.json",
        kind: "bind",
        expect: { kind: "absent" },
        cid: manifest.cid,
      },
    ],
  });
  const core = new SilvermoonCore({ root: draft.client });
  await core.apply({
    actor: { kind: "assistant" },
    expectedGeneration: generation,
    action: { type: "squad.setName", name: "R3 contract" },
  });
  const { headCid } = await draft.client.content.snapshot();
  const target = { root: headCid, path: "/" };
  const { entries } = await draft.client.content.list({
    target,
    after: null,
    limit: 200,
  });
  const tree = [
    [
      headCid,
      {
        kind: "directory",
        entries: entries.map(({ name, cid }) => [name, cid]),
      },
    ],
  ];
  for (const { name, cid, kind } of entries) {
    assert.equal(kind, "file");
    const file = await draft.client.downloadFile({
      target: { root: headCid, path: `/${name}` },
    });
    tree.push([
      cid,
      { kind, text: Buffer.concat(await file.stream.toArray()).toString() },
    ]);
  }
  const car = await draft.client.downloadCar({ target });
  console.log(
    JSON.stringify(
      {
        root: headCid,
        carHex: Buffer.concat(await car.stream.toArray()).toString("hex"),
        tree,
        emptyDirectory,
      },
      null,
      2,
    ),
  );
} finally {
  await fixture.dispose();
}
