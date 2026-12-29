import { mkdtemp, rmdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { finished } from "node:stream/promises";
import { fileURLToPath } from "node:url";
import type { Params, Result } from "@silvermoon-ai/runtime-protocol";
import {
  deadline,
  decode,
  diagnostic,
  errorCode,
  exact,
  fail,
  observer,
  record,
  sha,
  strictJson,
  text,
  unresolved,
} from "./internal.ts";
import type { Handle, Observation, State } from "./internal.ts";
import { linuxSupervisor } from "./process.ts";
import type { ManagedProcess, Supervisor } from "./process.ts";

type Binding = Pick<
  Params<"task.stage.submission.review">,
  "submissionId" | "gateId"
> & {
  executionId: string;
  artifactDigest: string;
};
type File = { path: string; kind: "file"; bytes: Uint8Array; digest: string };
export interface CheckPlan {
  binding: Binding;
  checkerRef: string;
  checker: readonly File[];
  input: readonly File[];
  timeoutMs: number;
  parameters: Readonly<Record<string, string | boolean | number>>;
  authorized(ref: string): boolean;
  verifyArtifact(files: readonly File[]): boolean;
  isCurrent(): boolean;
  observe?(event: Observation): void;
}
type Evidence = { path: string | null; rule: string; line: number | null };
export type CheckResult =
  | {
      kind: "decision";
      verdict: "pass" | "fail";
      reason: string | null;
      evidence: Evidence[];
    }
  | { kind: "error"; diagnostic: string }
  | { kind: "cancelled" };

export function projectCheckResult(
  result: CheckResult,
): Result<"execution.get">["result"] {
  switch (result.kind) {
    case "decision":
      return { kind: "check", outcome: result.verdict };
    case "error":
      return { kind: "error", code: result.diagnostic };
    case "cancelled":
      return { kind: "cancelled" };
  }
}

const moduleLimit = 1024 * 1024;
const inputLimit = 4 * 1024 * 1024;
const outputLimit = 64 * 1024;
const host = fileURLToPath(new URL("./checker-host.js", import.meta.url));
const hash = /^[a-f0-9]{64}$/;
const bindingKeys = [
  "executionId",
  "submissionId",
  "gateId",
  "artifactDigest",
] as const;
const pathValid = (path: string) =>
  text(path) &&
  !/[\x00-\x1f\\:]/u.test(path) &&
  path.split("/").every((part) => part && part !== "." && part !== "..");

function freeze(files: readonly File[], limit: number) {
  if (files.length > 1024) fail("LIMIT");
  const seen = new Set<string>();
  const copy = [];
  let size = 0;
  for (const file of files) {
    if (file.kind !== "file" || !pathValid(file.path) || seen.has(file.path))
      fail("CHECK_PATH");
    seen.add(file.path);
    size += file.bytes.byteLength;
    if (size > limit) fail("LIMIT");
    const bytes = Buffer.from(file.bytes);
    if (!hash.test(file.digest) || sha(bytes) !== file.digest)
      fail("DIGEST_MISMATCH");
    copy.push({ path: file.path, kind: file.kind, bytes, digest: file.digest });
  }
  return copy.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
}

function entry(
  manifest: Buffer,
  parameters: Readonly<Record<string, unknown>>,
) {
  const meta = strictJson(manifest, "CHECK_MANIFEST");
  if (
    !record(meta) ||
    !exact(meta, ["version", "entry", "parameters"]) ||
    meta.version !== 1 ||
    typeof meta.entry !== "string" ||
    !pathValid(meta.entry) ||
    !record(meta.parameters) ||
    meta.entry === "checker.json"
  )
    fail("CHECK_MANIFEST");
  for (const [id, spec] of Object.entries(meta.parameters)) {
    if (!text(id) || !record(spec) || typeof spec.required !== "boolean")
      fail("CHECK_MANIFEST");
    if (
      spec.type === "boolean" || spec.type === "number"
        ? !exact(spec, ["type", "required"])
        : spec.type !== "string" ||
          (!exact(spec, ["type", "required"]) &&
            !exact(spec, ["type", "required", "enum"]))
    )
      fail("CHECK_MANIFEST");
    const values = spec.enum;
    if (
      values !== undefined &&
      (!Array.isArray(values) ||
        !values.length ||
        !values.every((v) => typeof v === "string") ||
        new Set(values).size !== values.length)
    )
      fail("CHECK_MANIFEST");
    if (!Object.hasOwn(parameters, id)) {
      if (spec.required) fail("CHECK_PARAMETERS");
    } else {
      const value = parameters[id];
      if (
        typeof value !== spec.type ||
        (typeof value === "number" && !Number.isFinite(value)) ||
        (Array.isArray(values) &&
          (typeof value !== "string" || !values.includes(value)))
      ) {
        fail("CHECK_PARAMETERS");
      }
    }
  }
  const specs = meta.parameters;
  if (Object.keys(parameters).some((id) => !Object.hasOwn(specs, id)))
    fail("CHECK_PARAMETERS");
  return meta.entry;
}

function decision(
  bytes: Buffer,
  binding: Binding,
  files: ReturnType<typeof freeze>,
): CheckResult {
  const output = strictJson(bytes, "CHECK_OUTPUT");
  if (
    !record(output) ||
    !exact(output, ["version", "binding", "verdict", "reason", "evidence"]) ||
    output.version !== 1 ||
    (output.verdict !== "pass" && output.verdict !== "fail") ||
    !(output.verdict === "pass"
      ? output.reason === null
      : text(output.reason)) ||
    !Array.isArray(output.evidence) ||
    output.evidence.length === 0 ||
    output.evidence.length > 128
  )
    fail("CHECK_OUTPUT");
  const echoed = output.binding;
  if (
    !record(echoed) ||
    !exact(echoed, bindingKeys) ||
    bindingKeys.some((key) => echoed[key] !== binding[key])
  )
    fail("BINDING_MISMATCH");
  const evidence: Evidence[] = output.evidence.map((item) => {
    if (
      !record(item) ||
      !exact(item, ["path", "rule", "line"]) ||
      !text(item.rule) ||
      !(item.path === null || typeof item.path === "string") ||
      !(
        item.line === null ||
        (typeof item.line === "number" &&
          Number.isSafeInteger(item.line) &&
          item.line > 0)
      )
    )
      fail("CHECK_OUTPUT");
    if (item.path === null) {
      if (item.line !== null) fail("CHECK_OUTPUT");
    } else {
      const file = files.find((file) => file.path === item.path);
      if (!file) fail("CHECK_OUTPUT");
      if (typeof item.line === "number") {
        let content: string;
        try {
          content = decode(file.bytes);
        } catch {
          fail("CHECK_OUTPUT");
        }
        if (
          content.includes("\0") ||
          item.line >
            content.split(/\r\n|\n|\r/).length - Number(/[\r\n]$/.test(content))
        )
          fail("CHECK_OUTPUT");
      }
    }
    return { path: item.path, rule: item.rule, line: item.line };
  });
  return {
    kind: "decision",
    verdict: output.verdict,
    reason: typeof output.reason === "string" ? output.reason : null,
    evidence,
  };
}

export function startCheck(
  plan: CheckPlan,
  supervisor: Supervisor = linuxSupervisor,
): Handle<CheckResult> {
  const { checkerRef, timeoutMs, authorized, isCurrent, verifyArtifact } = plan;
  const emit = observer(plan.observe);
  const lifecycle: { state: State } = { state: "starting" };
  let phase = "preflight";
  let cancellation: string | undefined;
  let child: ManagedProcess | undefined;
  let interrupt: () => void = () => {};
  const change = (state: State) => {
    lifecycle.state = state;
    emit({ state, phase });
  };
  const cancel = (reason: string) => {
    if (cancellation || lifecycle.state === "finished") return;
    cancellation = reason;
    change("cancelling");
    interrupt();
  };
  const done = (async (): Promise<CheckResult> => {
    change("starting");
    let clear: (() => void) | undefined;
    let cwd: string | undefined;
    let result: CheckResult;
    try {
      const until = performance.now() + timeoutMs;
      clear = deadline(timeoutMs, () => cancel("TIMEOUT"));
      const binding = { ...plan.binding };
      if (
        !exact(binding, bindingKeys) ||
        !text(binding.executionId) ||
        !text(binding.gateId) ||
        !text(binding.artifactDigest) ||
        !Number.isSafeInteger(binding.submissionId) ||
        binding.submissionId < 1
      )
        fail("BINDING_MISMATCH");
      if (!authorized(checkerRef)) fail("CHECK_UNAUTHORIZED");
      const checker = freeze(plan.checker, moduleLimit + outputLimit);
      if (
        sha(JSON.stringify(checker.map((file) => [file.path, file.digest]))) !==
        checkerRef
      )
        fail("DIGEST_MISMATCH");
      const files = freeze(plan.input, inputLimit);
      if (
        !verifyArtifact(
          files.map((file) => ({ ...file, bytes: Buffer.from(file.bytes) })),
        )
      )
        fail("DIGEST_MISMATCH");
      const parameters = { ...plan.parameters };
      const manifest = checker.find((file) => file.path === "checker.json");
      if (!manifest || manifest.bytes.length > outputLimit)
        fail("CHECK_MANIFEST");
      const executable = entry(manifest.bytes, parameters);
      const module = checker.find((file) => file.path === executable);
      if (!module || module.bytes.length > moduleLimit) fail("CHECK_MANIFEST");
      const input = JSON.stringify({
        version: 1,
        binding,
        parameters,
        timeoutMs,
        files: files.map((file) => ({
          path: file.path,
          base64: file.bytes.toString("base64"),
        })),
      });
      if (Buffer.byteLength(input) > inputLimit) fail("LIMIT");
      const request = JSON.stringify({
        module: module.bytes.toString("base64"),
        input,
      });
      if (Buffer.byteLength(request) > 6 * 1024 * 1024) fail("LIMIT");
      if (!isCurrent()) fail("BINDING_MISMATCH");
      phase = "host";
      cwd = await mkdtemp(join(tmpdir(), "sm-checker-"));
      if (performance.now() >= until) cancel("TIMEOUT");
      if (cancellation) fail(cancellation);
      child = await supervisor.start({
        command: process.execPath,
        args: ["--max-old-space-size=64", host],
        cwd,
        env: {},
      });
      emit({ phase, instance: child.instance });
      const { child: hostChild } = child;
      const frames: Buffer[] = [];
      let total = 0;
      if (cancellation) fail(cancellation);
      const closed = finished(hostChild.stdout, {
        readable: true,
        writable: false,
        cleanup: true,
      });
      hostChild.stdout.on("data", (chunk: Buffer) => {
        total += chunk.length;
        if (total > outputLimit) cancel("LIMIT");
        else frames.push(chunk);
      });
      const interrupted = new Promise<never>((_, reject) => {
        interrupt = () => reject(new Error("CHECK_INTERRUPTED"));
      });
      hostChild.stdin.end(request);
      change("running");
      const exit = await Promise.race([
        interrupted,
        closed.then(() => child!.exit),
        child.exit.then(async (value) =>
          value.code !== 0 ? value : (await closed, value),
        ),
      ]);
      interrupt = () => {};
      if (performance.now() >= until) cancel("TIMEOUT");
      if (cancellation) fail(cancellation);
      if (exit.code !== 0)
        fail(
          exit.code === 21
            ? "ISOLATION"
            : exit.code === 22
              ? "CHECK_TRAP"
              : exit.code === 23
                ? "CHECK_OUTPUT"
                : exit.code === 24
                  ? "LIMIT"
                  : "CHECK_EXIT",
        );
      result = decision(Buffer.concat(frames), binding, files);
    } catch (error) {
      if (errorCode(error) === "PROCESS_CLEANUP_UNCONFIRMED") {
        change("cancelling");
        emit({ phase, diagnostic: "ISOLATION" });
        return unresolved();
      }
      result = { kind: "error", diagnostic: diagnostic(error, "CHECK_IO") };
    } finally {
      clear?.();
      interrupt = () => {};
    }
    phase = "cleanup";
    if (child) {
      const proof = await child.stop().catch(() => null);
      if (!proof) {
        if (lifecycle.state !== "cancelling") change("cancelling");
        emit({ phase, diagnostic: "ISOLATION" });
        return unresolved();
      }
      emit({ phase, termination: proof });
      if (proof === "exited") {
        const exit = await child.exit;
        emit({ phase, exitCode: exit.code, signal: exit.signal });
      }
    }
    if (cwd) {
      try {
        await rmdir(cwd);
      } catch {
        result = { kind: "error", diagnostic: "CHECK_CLEANUP" };
      }
    }
    if (cancellation)
      result =
        cancellation === "CANCELLED"
          ? { kind: "cancelled" }
          : { kind: "error", diagnostic: cancellation };
    if (result.kind === "decision") {
      try {
        if (!isCurrent() || !authorized(checkerRef)) fail("BINDING_MISMATCH");
      } catch {
        result = { kind: "error", diagnostic: "BINDING_MISMATCH" };
      }
    }
    if (result.kind === "error") emit({ phase, diagnostic: result.diagnostic });
    change("finished");
    return result;
  })();
  return { done, cancel: () => cancel("CANCELLED") };
}
