import { mkdtemp, readFile, rm, rmdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { request } from "node:http";
import type { IncomingMessage } from "node:http";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";
import { startControlled } from "../src/process-host.js";
import { startDaemon } from "../src/index.js";
import { MemoryReceipts, uuidV7 } from "../src/gateway.js";
import { Executions } from "../src/executions.js";
import { ResourcePool } from "../src/supervisor.js";
import { makeTestHome } from "./fixtures/home.js";

const command = `
  const { spawn } = require('node:child_process');
  const { writeFileSync } = require('node:fs');
  const descendant = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], {stdio:'ignore'});
  writeFileSync(process.argv[1], String(descendant.pid));
  setInterval(() => {}, 1000);
`;

it.each(["crash", "hang"])(
  "AC-9 isolation closes A streams and trees on %s while B and Home respond",
  async (fault) => {
    const dir = await makeTestHome("sm-isolate-");
    const file = join(dir, "descendant");
    const a = uuidV7();
    const b = uuidV7();
    const watched = new Set<string>();
    const daemon = await startDaemon({
      home: dir,
      squadModule: fileURLToPath(
        new URL("./fixtures/squad.mjs", import.meta.url),
      ),
      application: ({ squads }) => ({
        authorize: () => true,
        async read({ request, signal }) {
          if (request.method === "adapter.list")
            return { items: [], next: null };
          if (request.method !== "squad.get")
            throw new Error("unexpected request");
          const { squadId } = request.params;
          await squads.read(squadId, signal, squadId === a ? fault : undefined);
          return {
            id: squadId,
            generation: squadId,
            rev: 1,
            name: "test",
            description: "",
          };
        },
        watch({ request }) {
          if (request.method !== "runtime.subscribe")
            throw new Error("unexpected request");
          const { squadId } = request.params;
          return {
            listen() {
              watched.add(squadId);
              return () => {
                watched.delete(squadId);
              };
            },
            async current() {
              const child = await squads.use(
                squadId,
                new AbortController().signal,
                (instance) => instance.runtimeId,
              );
              return [
                { event: "bundle", data: { cid: "bafy-example" } },
                { event: "runtime", data: { runtimeId: child, rev: 0 } },
              ];
            },
          };
        },
      }),
      receipts: new MemoryReceipts(),
      recover: async () => {},
      stopExecutions: async () => {},
      report: () => {},
    });
    const { token } = daemon.grants.issue({
      actor: "Assistant",
      principalId: "owner",
      methods: ["adapter.list", "squad.get", "runtime.subscribe"],
      squadIds: [a, b],
      expiresAt: Date.now() + 30_000,
    });
    const send = (method: string, params: object, stream = false) =>
      new Promise<IncomingMessage>((resolve, reject) => {
        const req = request(
          {
            socketPath: daemon.addresses.ipc,
            agent: false,
            path: stream ? "/events" : "/rpc",
            method: "POST",
            headers: {
              authorization: `Bearer ${token}`,
              accept: stream ? "text/event-stream" : "application/json",
              "content-type": "application/json",
            },
          },
          resolve,
        );
        req.on("error", reject);
        req.end(
          JSON.stringify({ jsonrpc: "2.0", id: uuidV7(), method, params }),
        );
      });
    const streams: IncomingMessage[] = [];
    async function rpc(method: string, params: object): Promise<unknown> {
      const response = await send(method, params);
      let result = "";
      for await (const chunk of response) result += String(chunk);
      return JSON.parse(result);
    }
    try {
      await daemon.executions.start(a, "A1", ["shared"], process.execPath, [
        "-e",
        command,
        file,
      ]);
      const pid = await pidFrom(file);
      for (const squadId of [a, b]) {
        const response = await send("runtime.subscribe", { squadId }, true);
        streams.push(response);
        expect(response.statusCode).toBe(200);
        response.on("error", () => {});
        response.resume();
      }
      const faulted = rpc("squad.get", { squadId: a });
      await expect(rpc("squad.get", { squadId: b })).resolves.toHaveProperty(
        "result.id",
        b,
      );
      await expect.poll(() => watched.size, { timeout: 10_000 }).toBe(1);
      await expect(faulted).resolves.toHaveProperty(
        "error.data.code",
        "UNAVAILABLE",
      );
      expect(watched).toEqual(new Set([b]));
      await expect.poll(() => streams[0]!.destroyed).toBe(true);
      expect(streams[1]!.destroyed).toBe(false);
      for (const [method, params] of [
        ["squad.get", { squadId: b }],
        ["adapter.list", { page: { limit: 1, cursor: null } }],
      ] as const) {
        await expect(rpc(method, params)).resolves.toHaveProperty("result");
      }
      await expect
        .poll(
          () => {
            try {
              process.kill(pid, 0);
              return false;
            } catch (error) {
              if (
                error instanceof Error &&
                "code" in error &&
                error.code === "ESRCH"
              )
                return true;
              throw error;
            }
          },
          { timeout: 5000 },
        )
        .toBe(true);
      await expect.poll(() => daemon.resources.hasLease(a)).toBe(false);
    } finally {
      for (const stream of streams) stream.destroy();
      await daemon.stop();
      await rm(file, { force: true });
      await rm(join(dir, "run", "owner.sqlite"), { force: true });
      await rmdir(join(dir, "run"));
      await rmdir(dir);
    }
  },
  18_000,
);

it("AC-9 cleanup releases only a confirmed lease after normal exit, not an unconfirmed start", async () => {
  const dir = await mkdtemp(join(tmpdir(), "sm-normal-"));
  const file = join(dir, "descendant");
  const finish = join(dir, "finish");
  const resources = new ResourcePool();
  const errors: string[] = [];
  const executions = new Executions(
    resources,
    () => {},
    (id) => {
      errors.push(id);
    },
  );
  try {
    await executions.start("A", "A1", ["shared"], process.execPath, [
      "-e",
      command +
        `
      const { existsSync } = require("node:fs");
      setInterval(() => { if (existsSync(process.argv[2])) process.exit(0); }, 20);
      `,
      file,
      finish,
    ]);
    const pid = await pidFrom(file);
    expect(resources.reserve("B", "B1", ["shared"])).toBeUndefined();
    await writeFile(finish, "");
    await expect.poll(() => resources.hasLease("A")).toBe(false);
    expect(() => process.kill(pid, 0)).toThrow(/ESRCH/);
    await expect(
      executions.start(
        "B",
        "B2",
        ["shared"],
        `${process.execPath}.missing`,
        [],
      ),
    ).rejects.toThrow("PROCESS_CLEANUP_UNCONFIRMED");
    expect(errors).toEqual(["B2"]);
    expect(resources.reserve("A", "A2", ["shared"])).toBeUndefined();
    await expect(executions.close()).rejects.toThrow(
      "PROCESS_CLEANUP_UNCONFIRMED",
    );
    expect(resources.hasLease("B")).toBe(true);
  } finally {
    await executions.cancel("A1");
    await rm(file, { force: true });
    await rm(finish, { force: true });
    await rmdir(dir);
  }
}, 12_000);

it("AC-9 cleanup reaps managed descendants even if the request drain times out", async () => {
  const dir = await makeTestHome("sm-stop-");
  const file = join(dir, "descendant");
  const entered = Promise.withResolvers<void>();
  const read = Promise.withResolvers<never[]>();
  let hostCleanups = 0;
  const daemon = await startDaemon({
    home: dir,
    application: {
      authorize: () => true,
      read: () => {
        entered.resolve();
        return read.promise;
      },
    },
    receipts: new MemoryReceipts(),
    recover: async () => {},
    stopExecutions: async () => {
      hostCleanups++;
    },
    report: () => {},
  });
  const { token } = daemon.grants.issue({
    actor: "Assistant",
    principalId: "owner",
    methods: ["adapter.list"],
    squadIds: [],
    expiresAt: Date.now() + 30_000,
  });
  try {
    await daemon.executions.start("A", "A1", ["shared"], process.execPath, [
      "-e",
      command,
      file,
    ]);
    const pid = await pidFrom(file);
    const req = request({
      socketPath: daemon.addresses.ipc,
      path: "/rpc",
      method: "POST",
      headers: {
        authorization: `Bearer ${token}`,
        accept: "application/json",
        "content-type": "application/json",
      },
    });
    req.on("error", () => {});
    req.end(
      JSON.stringify({
        jsonrpc: "2.0",
        id: uuidV7(),
        method: "adapter.list",
        params: { page: { limit: 1, cursor: null } },
      }),
    );
    await entered.promise;
    await expect(daemon.stop()).rejects.toThrow();
    expect(() => process.kill(pid, 0)).toThrow(/ESRCH/);
    expect(hostCleanups).toBe(1);
    expect(daemon.resources.reserve("B", "B1", ["shared"])).toBeDefined();
    await expect(readFile(daemon.addresses.discovery)).resolves.toBeDefined();
    read.resolve([]);
    await expect(daemon.stop()).resolves.toBeUndefined();
  } finally {
    read.resolve([]);
    await daemon.executions.close();
    await daemon.stop().catch(() => undefined);
    await rm(file, { force: true });
    for (const name of ["endpoint.json", "owner.sqlite"])
      await rm(join(dir, "run", name), { force: true });
    await rmdir(join(dir, "run"));
    await rmdir(dir);
  }
}, 22_000);

it("AC-9 cleanup delivers cooperative cancellation before escalating", async () => {
  const dir = await mkdtemp(join(tmpdir(), "sm-cooperate-"));
  const file = join(dir, "child");
  const cancelled = join(dir, "cancelled");
  const execution = await startControlled(process.execPath, [
    "-e",
    `
        const { writeFileSync } = require("node:fs");
        const stop = () => { writeFileSync(process.argv[2], "cancelled"); process.exit(0); };
        if (process.platform === "win32") process.stdin.on("data", stop).resume();
        else process.on("SIGTERM", stop);
        writeFileSync(process.argv[1], String(process.pid));
        setInterval(() => {}, 1000);
        `,
    file,
    cancelled,
  ]);
  try {
    const pid = await pidFrom(file);
    await expect(execution.stop()).resolves.toBe("empty");
    await expect(readFile(cancelled, "utf8")).resolves.toBe("cancelled");
    expect(() => process.kill(pid, 0)).toThrow(/ESRCH/);
  } finally {
    await execution.stop();
    await rm(file, { force: true });
    await rm(cancelled, { force: true });
    await rmdir(dir);
  }
}, 12_000);
async function pidFrom(file: string) {
  for (let i = 0; i < 80; i++) {
    try {
      const pid = Number(await readFile(file, "utf8"));
      if (pid > 0) return pid;
    } catch (error) {
      if (
        !(error instanceof Error) ||
        !("code" in error) ||
        error.code !== "ENOENT"
      )
        throw error;
    }
    await delay(25);
  }
  throw new Error("DESCENDANT_NOT_READY");
}

it("AC-9 cleanup waits for native proof that a real descendant has exited", async () => {
  const dir = await mkdtemp(join(tmpdir(), "sm-tree-"));
  const file = join(dir, "descendant");
  const execution = await startControlled(process.execPath, [
    "-e",
    command,
    file,
  ]);
  try {
    const pid = await pidFrom(file);
    expect(() => process.kill(pid, 0)).not.toThrow();
    await expect(execution.stop()).resolves.toBe("empty");
    expect(() => process.kill(pid, 0)).toThrow(/ESRCH/);
  } finally {
    await execution.stop();
    await rm(file, { force: true });
    await rmdir(dir);
  }
}, 12_000);

it("AC-9 cleanup reaps the execution tree when the owner process dies without stop", async () => {
  const dir = await mkdtemp(join(tmpdir(), "sm-tree-owner-"));
  const file = join(dir, "descendant");
  const program = `
    import { startControlled } from "@silvermoon-ai/runtime-daemon";
    await startControlled(process.execPath, ["-e", process.argv[1], process.argv[2]]);
    setInterval(() => {}, 1000);
  `;
  const owner = spawn(
    process.execPath,
    ["--input-type=module", "-e", program, command, file],
    {
      stdio: "ignore",
      windowsHide: true,
    },
  );
  const exited = once(owner, "exit");
  try {
    const pid = await pidFrom(file);
    expect(() => process.kill(pid, 0)).not.toThrow();
    owner.kill("SIGKILL");
    await exited;
    await expect
      .poll(
        () => {
          try {
            process.kill(pid, 0);
            return false;
          } catch (error) {
            if (
              error instanceof Error &&
              "code" in error &&
              error.code === "ESRCH"
            )
              return true;
            throw error;
          }
        },
        { timeout: 5000 },
      )
      .toBe(true);
  } finally {
    if (owner.exitCode === null && owner.signalCode === null)
      owner.kill("SIGKILL");
    await exited;
    await rm(file, { force: true });
    await rmdir(dir);
  }
}, 10_000);
