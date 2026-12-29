import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, readdir, rm, rmdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { expect, it } from "vitest";

const program = `
  import { startDaemon } from "@silvermoon-ai/runtime-daemon";
  const receipts = { get: () => undefined, set: () => {}, blocked: () => false };
  try {
    const daemon = await startDaemon({
      home: process.argv[1],
      application: { authorize: () => false },
      receipts,
      recover: async () => {},
      stopExecutions: async () => {},
      report: () => {},
    });
    console.log(JSON.stringify(daemon.addresses));
    process.stdin.resume();
    process.stdin.on("end", async () => { await daemon.stop(); });
  } catch (error) {
    console.log(JSON.stringify({ error: error.message }));
    process.exitCode = 1;
  }
`;

function launch(home: string) {
  const child = spawn(
    process.execPath,
    ["--input-type=module", "-e", program, home],
    {
      stdio: ["pipe", "pipe", "ignore"],
      windowsHide: true,
    },
  );
  const lines = createInterface({ input: child.stdout });
  const ready = once(lines, "line").then(([line]) => {
    lines.close();
    return JSON.parse(String(line)) as {
      bootId?: string;
      discovery?: string;
      error?: string;
    };
  });
  return { child, ready, exited: once(child, "exit") };
}

it("AC-1 locks one physical Home across processes and recovers after a crash", async () => {
  const home = await mkdtemp(join(tmpdir(), "sm-home-"));
  const other = await mkdtemp(join(tmpdir(), "sm-home-"));
  const children: ReturnType<typeof launch>[] = [];
  function start(dir: string) {
    const server = launch(dir);
    children.push(server);
    return server;
  }
  async function cleanup(dir: string) {
    const run = join(dir, "run");
    try {
      for (const name of await readdir(run)) {
        expect(["daemon.sock", "endpoint.json", "owner.sqlite"]).toContain(
          name,
        );
        await rm(join(run, name), { force: true });
      }
      await rmdir(run);
    } catch (error) {
      if (
        !(error instanceof Error) ||
        !("code" in error) ||
        error.code !== "ENOENT"
      )
        throw error;
    }
    await rmdir(dir);
  }
  try {
    await mkdir(join(home, "alias"), { mode: 0o700 });
    const alias = `${join(home, "alias")}${process.platform === "win32" ? "\\.." : "/.."}`;
    const first = start(home);
    const second = start(alias);
    const third = start(other);
    const [a, b, separate] = await Promise.all([
      first.ready,
      second.ready,
      third.ready,
    ]);
    expect([a.error, b.error].filter(Boolean)).toEqual(["HOME_IN_USE"]);
    const winner = a.error ? second : first;
    const published = a.error ? b : a;
    expect(separate.bootId).toBeDefined();
    expect(published.discovery).toBeDefined();
    expect(
      JSON.parse(await readFile(published.discovery!, "utf8")),
    ).toMatchObject({ bootId: published.bootId });
    winner.child.kill("SIGKILL");
    await winner.exited;
    const restarted = start(home);
    const next = await restarted.ready;
    expect(next.bootId).toBeDefined();
    expect(next.bootId).not.toBe(published.bootId);
  } finally {
    await Promise.all(
      children.map(async (server) => {
        if (!server.child.stdin.destroyed) server.child.stdin.end();
        await server.exited;
      }),
    );
    await rmdir(join(home, "alias"));
    await Promise.all([cleanup(home), cleanup(other)]);
  }
}, 15_000);
