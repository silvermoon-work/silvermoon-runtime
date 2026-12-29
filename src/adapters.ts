import { open, stat } from "node:fs/promises";
import { constants } from "node:fs";
import { isAbsolute, join } from "node:path";
import type { Params, Result } from "@silvermoon-ai/runtime-protocol";
import {
  AcpConnection,
  configOptions,
  initialize,
  modelOption,
  policyOption,
} from "./acp.ts";
import type { Capabilities, Config } from "./acp.ts";
import {
  deadline,
  diagnostic,
  errorCode,
  exact,
  fail,
  record,
  sha,
  strictJson,
  text,
} from "./internal.ts";
import { identity } from "./process.ts";
import type { ManagedProcess, Supervisor } from "./process.ts";

export interface Adapter {
  id: string;
  name: string;
  command: string;
  args: readonly string[];
  startDir: string;
}
type Status = Result<"adapter.get">["status"];
type Option = { id: string } & (
  | { type: "select"; values: readonly string[] }
  | { type: "boolean"; values: readonly boolean[] }
);
type ModelManifest = {
  adapterId: string;
  program: string;
  config: string;
  model: string;
  options: readonly Option[];
};
export interface Probe {
  id: string;
  status: Status;
  capabilities: Capabilities | null;
  models: Result<"adapter.get">["models"];
  options: readonly Option[] | null;
  diagnostic: string | null;
}
const maxConfig = 1024 * 1024;
const sorted = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
const id = (value: unknown): value is string =>
  text(value) && value === value.trim();
const execPath = (value: unknown): value is string =>
  typeof value === "string" && !value.includes("\0") && isAbsolute(value);

function adapter(value: unknown): Adapter {
  if (
    !record(value) ||
    !exact(value, ["id", "name", "command", "args", "startDir"]) ||
    !id(value.id) ||
    !text(value.name) ||
    !execPath(value.command) ||
    !execPath(value.startDir) ||
    !Array.isArray(value.args) ||
    !value.args.every((arg) => typeof arg === "string" && !arg.includes("\0"))
  )
    fail("CONFIG_INVALID");
  return {
    id: value.id,
    name: value.name,
    command: value.command,
    args: value.args,
    startDir: value.startDir,
  };
}

function manifestOptions(proof: ModelManifest): Option[] {
  const keys = new Set<string>();
  return proof.options.map((option) => {
    if (
      !id(option.id) ||
      keys.has(option.id) ||
      (option.type === "select"
        ? !option.values.length ||
          !option.values.every(text) ||
          new Set(option.values).size !== option.values.length
        : option.type !== "boolean" ||
          option.values.length !== 2 ||
          !option.values.includes(true) ||
          !option.values.includes(false))
    )
      fail("OPTION_MISMATCH");
    keys.add(option.id);
    return option.type === "select"
      ? { id: option.id, type: option.type, values: [...option.values] }
      : { id: option.id, type: option.type, values: [...option.values] };
  });
}

export class AdapterDirectory {
  #config = "";
  #probed = new Map<string, { program: string; status: Status }>();
  constructor(
    readonly home: string,
    readonly supervisor?: Supervisor,
    readonly manifests: readonly ModelManifest[] = [],
  ) {}

  async #snapshot() {
    let file;
    try {
      file = await open(
        join(this.home, "adapters.json"),
        constants.O_RDONLY | constants.O_NONBLOCK,
      );
    } catch (error) {
      if (errorCode(error) !== "ENOENT") fail("CONFIG_READ");
      // Windows can return ENOENT when the parent exists but is a regular file.
      const home = await stat(this.home).catch((error) => {
        if (errorCode(error) === "ENOENT") return null;
        fail("CONFIG_READ");
      });
      if (home && !home.isDirectory()) fail("CONFIG_READ");
      this.#observeConfig("missing");
      return { digest: "missing", rows: [] };
    }
    let bytes: Buffer;
    try {
      if (!(await file.stat()).isFile()) fail("CONFIG_INVALID");
      const buffer = Buffer.alloc(maxConfig + 1);
      let total = 0;
      while (total < buffer.length) {
        const { bytesRead } = await file.read(
          buffer,
          total,
          buffer.length - total,
          null,
        );
        if (!bytesRead) break;
        total += bytesRead;
      }
      if (total > maxConfig) fail("CONFIG_INVALID");
      bytes = buffer.subarray(0, total);
    } catch (error) {
      fail(diagnostic(error, "CONFIG_READ"));
    } finally {
      await file.close();
    }
    const config = strictJson(bytes, "CONFIG_INVALID");
    if (
      !record(config) ||
      !exact(config, ["version", "adapters"]) ||
      config.version !== 1 ||
      !Array.isArray(config.adapters)
    )
      fail("CONFIG_INVALID");
    const rows = config.adapters
      .map(adapter)
      .sort((a, b) => sorted(a.id, b.id));
    if (new Set(rows.map((a) => a.id)).size !== rows.length)
      fail("CONFIG_INVALID");
    const digest = sha(bytes);
    this.#observeConfig(digest);
    return { digest, rows };
  }

  #observeConfig(digest: string) {
    if (this.#config !== digest) this.#probed.clear();
    this.#config = digest;
  }

  async resolve(id: string): Promise<Adapter> {
    const { rows } = await this.#snapshot();
    return rows.find((row) => row.id === id) ?? fail("ADAPTER_MISSING");
  }

  async list(
    page: Params<"adapter.list">["page"],
  ): Promise<Result<"adapter.list">> {
    if (!Number.isSafeInteger(page.limit) || page.limit < 1)
      fail("PAGE_INVALID");
    const { rows, digest } = await this.#snapshot();
    let offset = 0;
    if (page.cursor !== null) {
      const match = /^(missing|[0-9a-f]{64}):([1-9]\d*)$/.exec(page.cursor);
      if (!match) fail("PAGE_INVALID");
      if (match[1] !== digest) fail("CURSOR_STALE");
      offset = Number(match[2]);
      if (offset >= rows.length) fail("PAGE_INVALID");
    }
    const end = offset + Math.min(page.limit, 100);
    const items = await Promise.all(
      rows.slice(offset, end).map(async (row) => {
        const previous = this.#probed.get(row.id);
        const program = previous
          ? await identity(row.command, false).catch(() => "missing")
          : null;
        if (
          previous &&
          previous.program !== program &&
          this.#probed.get(row.id) === previous
        )
          this.#probed.delete(row.id);
        return {
          id: row.id,
          name: row.name,
          status: previous?.program === program ? previous.status : "unprobed",
        };
      }),
    );
    return {
      items,
      next:
        offset + items.length < rows.length
          ? `${digest}:${offset + items.length}`
          : null,
    };
  }

  async get({
    id,
    model,
  }: Params<"adapter.get">): Promise<Result<"adapter.get">> {
    const probe = await this.probe(id, model);
    const caps = probe.capabilities;
    const capabilities = [
      ...(caps?.append ? ["sessionCapabilities.systemPrompt"] : []),
      ...(caps?.http ? ["mcpCapabilities.http"] : []),
      ...(caps?.load ? ["loadSession"] : []),
      ...(caps?.resume ? ["sessionCapabilities.resume"] : []),
      ...(caps?.options ? ["sessionCapabilities.options"] : []),
    ];
    return {
      id: probe.id,
      status: probe.status,
      capabilities,
      models: probe.models,
      options:
        probe.options?.map((option) =>
          option.type === "select"
            ? { id: option.id, type: "string", values: [...option.values] }
            : { id: option.id, type: "boolean" },
        ) ?? null,
      diagnostics:
        probe.diagnostic === null
          ? []
          : [
              {
                code: probe.diagnostic,
                message: "Adapter 探测未能完成所请求的验证。",
              },
            ],
    };
  }

  async probe(id: string, model: string | null): Promise<Probe> {
    const { rows, digest } = await this.#snapshot();
    const row = rows.find((a) => a.id === id);
    if (!row) fail("NOT_FOUND");
    const result: Probe = {
      id,
      status: "unavailable",
      capabilities: null,
      models: null,
      options: null,
      diagnostic: null,
    };
    let program = "missing";
    let child: ManagedProcess | undefined;
    let conn: AcpConnection | undefined;
    let expired = false;
    const clear = deadline(10_000, () => {
      expired = true;
      conn?.break("TIMEOUT");
    });
    try {
      program = await identity(row.command, false);
      await identity(row.startDir, true);
      if (expired) fail("TIMEOUT");
      if (!this.supervisor) fail("ISOLATION");
      child = await this.supervisor.start({
        command: row.command,
        args: row.args,
        cwd: row.startDir,
      });
      conn = new AcpConnection(child);
      if (expired) fail("TIMEOUT");
      const caps = await initialize(conn, (value) => {
        result.capabilities = value;
      });
      if (conn.fault) fail(conn.fault);
      result.status = "available";
      let configs: Config[] | null = null;
      if (caps.options) {
        const { value } = await conn.call("session/options", {
          cwd: row.startDir,
        });
        if (conn.fault) fail(conn.fault);
        configs = configOptions(value.configOptions);
      }
      const selected = modelOption(configs);
      result.models = selected?.labels ?? null;
      if (model !== null) {
        if (selected && !selected.values.includes(model)) fail("MODEL_UNKNOWN");
        if (selected?.current === model) {
          result.options =
            configs
              ?.filter(policyOption)
              .map((option) =>
                option.type === "select"
                  ? { id: option.id, type: option.type, values: option.values }
                  : { id: option.id, type: option.type, values: option.values },
              ) ?? null;
        } else {
          const matches = this.manifests.filter(
            (m) =>
              m.adapterId === id &&
              m.config === digest &&
              m.program === program &&
              m.model === model,
          );
          const [proof] = matches;
          if (!proof || matches.length !== 1)
            fail(selected ? "OPTIONS_UNVERIFIED" : "MODELS_UNVERIFIED");
          result.options = manifestOptions(proof);
        }
      }
    } catch (error) {
      result.diagnostic = diagnostic(error, "PROBE_ERROR");
      if (result.diagnostic === "AUTH_REQUIRED") result.status = "unavailable";
    } finally {
      clear();
      if (child && !(await child.stop())) {
        result.status = "unavailable";
        result.diagnostic = "ISOLATION";
      }
      if (this.#config === digest)
        this.#probed.set(id, { program, status: result.status });
    }
    return result;
  }
}
