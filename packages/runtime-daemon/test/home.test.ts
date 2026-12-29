import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import {
  chmod,
  lstat,
  mkdir,
  readFile,
  readdir,
  rm,
  rmdir,
} from "node:fs/promises";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { expect, it } from "vitest";
import { startDaemon } from "../src/index.js";
import { MemoryReceipts } from "../src/gateway.js";
import { bindWindowsPipe } from "../src/windows-pipe.js";
import { makeTestHome } from "./fixtures/home.js";

it("AC-1 rejects broadly accessible Homes and rolls back an occupied IPC binding", async () => {
  const home = await makeTestHome("sm-home-acl-");
  const windows = process.platform === "win32";
  const options = {
    home,
    application: { authorize: () => false },
    receipts: new MemoryReceipts(),
    recover: async () => {},
    stopExecutions: async () => {},
    report: () => {},
  };
  const listeners: (() => Promise<void>)[] = [];
  const access = (directory: string, ...args: string[]) => {
    const result = spawnSync("icacls.exe", [directory, ...args], {
      windowsHide: true,
    });
    expect(result.status).toBe(0);
  };
  try {
    if (windows) access(home, "/grant", "*S-1-5-32-545:(RX)");
    else await chmod(home, 0o755);
    await expect(startDaemon(options)).rejects.toThrow(
      "HOME_DIRECTORY_UNTRUSTED",
    );
    if (windows) {
      access(home, "/remove:g", "*S-1-5-32-545");
      const run = join(home, "run");
      access(run, "/grant", "*S-1-5-32-545:(RX)");
      await expect(startDaemon(options)).rejects.toThrow(
        "HOME_DIRECTORY_UNTRUSTED",
      );
      access(run, "/remove:g", "*S-1-5-32-545");
    } else await chmod(home, 0o700);
    await expect(
      startDaemon({
        ...options,
        async recover(physical, bootId) {
          const collision = createServer();
          if (windows) {
            const key = createHash("sha256")
              .update(physical.toLowerCase())
              .digest("hex")
              .slice(0, 24);
            listeners.push(
              await bindWindowsPipe(
                collision,
                `\\\\.\\pipe\\silvermoon-${key}-${bootId}`,
              ),
            );
          } else {
            collision.listen(join(physical, "run", "daemon.sock"));
            await once(collision, "listening");
            listeners.push(
              () =>
                new Promise<void>((resolve, reject) =>
                  collision.close((error) =>
                    error ? reject(error) : resolve(),
                  ),
                ),
            );
          }
        },
      }),
    ).rejects.toThrow(windows ? "IPC_NATIVE_FAILED" : "EADDRINUSE");
    await expect(
      lstat(join(home, "run", "endpoint.json")),
    ).rejects.toHaveProperty("code", "ENOENT");
    await listeners.pop()!();
    const daemon = await startDaemon(options);
    listeners.push(daemon.stop);
    if (windows) {
      const pipeName = daemon.addresses.ipc.split("\\").at(-1);
      const script = `
        $ErrorActionPreference = 'Stop'
        $sid = [Security.Principal.WindowsIdentity]::GetCurrent().User
        $pipe = [IO.Pipes.NamedPipeClientStream]::new('.', '${pipeName}', [IO.Pipes.PipeDirection]::InOut)
        try {
          $pipe.Connect(3000)
          $acl = $pipe.GetAccessControl()
          $rules = @($acl.GetAccessRules($true, $true, [Security.Principal.SecurityIdentifier]))
          if (!$acl.AreAccessRulesProtected -or $rules.Count -ne 1 -or $rules[0].IdentityReference -ne $sid) { exit 2 }
        } finally { $pipe.Dispose() }
      `;
      const result = spawnSync(
        "powershell.exe",
        [
          "-NoProfile",
          "-NonInteractive",
          "-EncodedCommand",
          Buffer.from(script, "utf16le").toString("base64"),
        ],
        { windowsHide: true },
      );
      expect(result.status, result.stderr?.toString()).toBe(0);
    } else {
      expect((await lstat(daemon.addresses.ipc)).mode & 0o777).toBe(0o600);
      expect((await lstat(daemon.addresses.discovery)).mode & 0o777).toBe(
        0o600,
      );
      expect((await lstat(join(home, "run"))).mode & 0o777).toBe(0o700);
    }
  } finally {
    for (const close of listeners.reverse()) await close();
    await rm(join(home, "run", "owner.sqlite"), { force: true });
    await rmdir(join(home, "run"));
    await rmdir(home);
  }
}, 15_000);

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
  const home = await makeTestHome("sm-home-");
  const other = await makeTestHome("sm-home-");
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
