import { writeSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";
import { startDaemon } from "../packages/runtime-daemon/dist/index.js";
import { publicationKernelOptions } from "./publication-kernel.mjs";

const [home, scope, boundary] = process.argv.slice(2);
const executionKind = boundary.startsWith("checker-") ? "check" : "worker";
const executionBoundary = boundary.replace(/^checker-/, "");
const load = (env, name) =>
  import(
    pathToFileURL(join(process.env[env], "packages", name, "dist", "index.js"))
      .href
  );
const { L1Host } = await load("SM_IPAB", "host");
const { L1IpcClient, ensureSecureDirectory } = await load(
  "SM_IPAB",
  "host-client",
);
const { SilvermoonCore, abiVersion } = await load("SM_CORE", "core");
const kernelOptions = await publicationKernelOptions(process.env.SM_IPAB);

function cut(point) {
  writeSync(1, `${point}\n`);
  // Only the parent test terminates the child. No unwinding or daemon shutdown.
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
}

const prepare = DatabaseSync.prototype.prepare;
const exec = DatabaseSync.prototype.exec;
const armed = new WeakSet();
const validating = new WeakSet();
DatabaseSync.prototype.prepare = function (sql) {
  const stmt = prepare.call(this, sql);
  const isExecution = sql.startsWith("INSERT INTO executions ");
  const isPrepared = sql.startsWith("UPDATE requests SET state='prepared'");
  if (!isExecution && !isPrepared) return stmt;
  const run = stmt.run;
  stmt.run = (...args) => {
    const result = run.apply(stmt, args);
    if (isExecution && args[0] === scope && !validating.has(this)) {
      const { kind, status, launch } = JSON.parse(args[3]);
      if (
        kind === executionKind &&
        ((executionBoundary === "claim" && status === "starting" && !launch) ||
          (executionBoundary === "identity" &&
            status === "starting" &&
            launch?.identity) ||
          ((executionBoundary === "cancelling" ||
            executionBoundary.startsWith("cancel-")) &&
            status === "cancelling"))
      )
        armed.add(this);
    }
    if (
      isPrepared &&
      boundary === "prepared" &&
      JSON.parse(args[1]).facts?.some(
        ({ value }) => value.method === "task.stage.submission.propose",
      )
    )
      armed.add(this);
    return result;
  };
  return stmt;
};
DatabaseSync.prototype.exec = function (sql) {
  const result = exec.call(this, sql);
  if (sql === "SAVEPOINT validate_plan") validating.add(this);
  if (sql.startsWith("ROLLBACK TO validate_plan")) validating.delete(this);
  if (sql === "COMMIT" && armed.delete(this)) cut(boundary);
  if (sql === "ROLLBACK") armed.delete(this);
  return result;
};

const daemon = await startDaemon({
  home,
  publication: {
    homeId: "fixture",
    initialize: false,
    runner: true,
    core: { SilvermoonCore, abiVersion },
    host: {
      createStateDirectory: ensureSecureDirectory,
      createHost: (stateDir) =>
        new L1Host({
          stateDir,
          initTrust: true,
          maintenanceIntervalMs: 0,
          ...kernelOptions,
        }),
      createClient(stateDir) {
        const client = new L1IpcClient({ stateDir });
        if (boundary === "published" || boundary === "late-proof") {
          const route = client.localContent.private;
          const commit = route.content.commit;
          route.content.commit = async (input) => {
            const result = await commit(input);
            if (
              input.changes.some(
                ({ path }) => path === `/homes/fixture/squads/${scope}`,
              )
            )
              cut(boundary);
            return result;
          };
        }
        return client;
      },
    },
  },
  admitWorker: () => true,
  recover: async () => {},
  stopExecutions: async () => {},
  report: (code) => process.stderr.write(`${code}\n`),
});
if (boundary.startsWith("cancel-"))
  process.send({
    socketPath: daemon.addresses.ipc,
    token: daemon.grants.issue({
      actor: "Assistant",
      principalId: "crash-fixture",
      squadIds: [scope],
      methods: [
        "task.deactivate",
        "task.stage.submission.review",
        "task.stage.list",
      ],
      expiresAt: Date.now() + 60_000,
    }).token,
  });
