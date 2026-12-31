import { createClient, ClientError } from "@silvermoon-ai/runtime-client";
import type {
  ExportOptions,
  FileRead,
  PageMethod,
  RuntimeClient,
  Transport,
} from "@silvermoon-ai/runtime-client";
import { actions } from "@silvermoon-ai/runtime-protocol";
import type { Method, Request } from "@silvermoon-ai/runtime-protocol";
import type { Readable } from "node:stream";
import { assetKinds, commands, conditions, paging } from "./commands.js";
import { connect } from "./ipc.js";
import {
  fileBytes,
  HostError,
  InputError,
  isInput,
  materialize,
  object,
  parse,
  readInput,
  requestBytes,
  responseBytes,
} from "./inputs.js";
import type { Slots } from "./inputs.js";
import { openSource, presetExport, presetImport } from "./preset.js";

type Io = {
  stdin: Readable;
  stdout(text: string): void | Promise<void>;
  stderr(text: string): void | Promise<void>;
};
type Ports = {
  connect:
    | typeof connect
    | ((home: string | undefined, env: NodeJS.ProcessEnv) => Transport);
  read: typeof readInput;
  openSource?: typeof openSource;
};
const globals = { json: { kind: "flag" }, home: { kind: "short" } } as const;
const uuid7 =
  /^[a-f0-9]{8}-[a-f0-9]{4}-7[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/i;
const controls =
  /[\u0000-\u0008\u000b-\u001f\u007f-\u009f\u202a-\u202e\u2066-\u2069]/g;
const visible = (s: string) =>
  s.replace(
    controls,
    (ch) => `\\u${ch.charCodeAt(0).toString(16).padStart(4, "0")}`,
  );
const route = (id: string) => {
  if (!uuid7.test(id)) throw new InputError("--squad 必须是 UUIDv7。");
  return id;
};

function help(path: string) {
  const command = commands.get(path);
  if (!command) {
    const groups = [
      ...new Set(
        [...commands.keys()]
          .filter((name) => !path || name.startsWith(`${path} `))
          .map((name) => (path ? name : name.split(" ")[0])),
      ),
    ];
    return `Silvermoon Runtime 的本机终端入口\n用法：silvermoon-cli ${path ? `${path} <动作>` : "<命令>"} [选项]\n命令：${groups.join("、")}\n示例：silvermoon-cli squad list --json\n参阅 docs/silvermoon-cli.md；各命令可用 -h / --help。\n`;
  }
  const slots: Slots = { ...command.slots, ...globals };
  const usage = Object.entries(slots).map(([name, slot]) => {
    const value =
      slot.kind === "flag"
        ? ""
        : isInput(slot)
          ? slot.kind === "scope"
            ? " <all|file|->"
            : " <file|->"
          : ` <${slot.choices?.join("|") ?? (slot.kind === "short" ? name : "整数")}>`;
    const spelling = `--${name}${value}${slot.repeat ? " ..." : ""}`;
    return slot.required ? spelling : `[${spelling}]`;
  });
  return `${command.label}（${command.squad ? "Squad 级，必须明确指定小队" : "Home 级，不接受 --squad"}）\n用法：silvermoon-cli ${path} ${usage.join(" ")}\n文件一律为 UTF-8；多个值请重复选项名；每次最多一处 -。\n示例与互斥规则：docs/silvermoon-cli.md\n`;
}

async function pages(
  client: RuntimeClient,
  request: Request,
  maxPages: number,
  signal: AbortSignal,
) {
  if (!("page" in request.params)) throw new Error("Missing registered page");
  const { page, ...query } = request.params;
  const result = [];
  let bytes = 0;
  // The protocol registry has already checked the correlated method and paged query.
  for await (const { response } of client.pages(
    request.method as PageMethod,
    query,
    { limit: page.limit, maxPages, signal },
  )) {
    if ((bytes += Buffer.byteLength(JSON.stringify(response))) > responseBytes)
      throw new ClientError("limit", "Page output budget exceeded");
    result.push(response);
  }
  return { pages: result };
}

async function readFileResult(result: FileRead) {
  try {
    const { meta } = result;
    if (meta.length > fileBytes) throw new HostError("FILE_LIMIT");
    const chunks: Uint8Array[] = [];
    let length = 0;
    for await (const chunk of result.bytes) {
      if ((length += chunk.byteLength) > meta.length)
        throw new HostError("FILE_FRAME_INVALID");
      chunks.push(chunk);
    }
    if (meta.length !== length) throw new HostError("FILE_TRUNCATED");
    return {
      meta,
      encoding: "base64",
      content: Buffer.concat(chunks, length).toString("base64"),
    };
  } finally {
    await result.close();
  }
}

function failure(cause: unknown, signal: AbortSignal) {
  const client = cause instanceof ClientError ? cause : undefined;
  const host =
    cause instanceof HostError
      ? cause
      : client?.cause instanceof HostError
        ? client.cause
        : undefined;
  const rpc = client?.rpc;
  const business = rpc && "data" in rpc ? rpc.data : undefined;
  const local = cause instanceof InputError;
  const reason = signal.reason;
  const interrupted =
    signal.aborted && (reason === "SIGINT" || reason === "SIGTERM");
  const denied = host?.access || business?.code === "FORBIDDEN";
  const commit =
    host?.access && client?.commit === "unknown" ? "rejected" : client?.commit;
  const code =
    business?.code ??
    host?.code ??
    (local
      ? "INVALID_INPUT"
      : (client?.kind.toUpperCase() ?? (interrupted ? reason : "INTERNAL")));
  const unknown =
    code === "COMMIT_UNKNOWN" ||
    (commit === "unknown" && code !== "REQUEST_EXPIRED");
  const input =
    local ||
    client?.kind === "input" ||
    client?.kind === "limit" ||
    client?.kind === "preset";
  let exit = 1;
  let recovery = "none";
  let hint = "命令未能完成。";
  if (unknown) {
    exit = 4;
    recovery = "reconcile";
    hint = "提交结果不明；请用原请求 ID 对账，不要以新请求重放。";
  } else if (interrupted) {
    exit = reason === "SIGINT" ? 130 : 143;
    hint = "本地操作已取消。";
  } else if (denied) {
    exit = 5;
    recovery = "check-access";
    hint = "访问被拒绝，请检查宿主授权和凭据。";
  } else if (host || client?.kind === "transport") {
    exit = 5;
    recovery = "check-io";
    hint = "本地 IPC、文件或内容宿主不可用。";
  } else if (input) {
    exit = 2;
    recovery = "fix-input";
    hint =
      cause instanceof InputError
        ? cause.message
        : "输入、格式或大小不符合约束。";
  } else if (client?.kind === "business" || client?.kind === "protocol") {
    exit = 3;
    hint = "Runtime 拒绝请求或返回无效响应。";
    if (code === "STALE") {
      recovery = "reobserve";
      hint = "观测版本已过期；请重新读取并核对操作意图。";
    }
    if (code === "BUSY") {
      recovery = "same-key-only";
      hint = "写请求处理中；只有持有原句柄的客户端可同键恢复。";
    }
    if (code === "REQUEST_EXPIRED") {
      recovery = "reconcile";
      hint = "请求已过期；这不表示未提交，请使用原 ID 对账。";
    }
    if (code === "CURSOR_STALE") {
      recovery = "discard-pages";
      hint = "游标已失效；丢弃本轮全部页面后再重新读取。";
    }
  }
  const versions = business?.details;
  const details =
    versions &&
    Object.fromEntries(
      Object.entries(versions).filter(
        ([key, value]) =>
          ((key === "index" || key === "rev" || key === "version") &&
            typeof value === "number") ||
          (key === "code" && typeof value === "string") ||
          (key === "generation" &&
            typeof value === "string" &&
            uuid7.test(value)) ||
          (key === "bundleCid" &&
            typeof value === "string" &&
            /^[a-zA-Z0-9]{1,128}$/.test(value)),
      ),
    );
  const issue = client?.issue;
  const preset = client?.preset;
  const message = `${code}：${hint}`;
  client?.intent?.dispose();
  return {
    exit,
    error: {
      kind:
        client?.kind ??
        (host
          ? denied
            ? "access"
            : "io"
          : local
            ? "input"
            : interrupted
              ? "cancelled"
              : "internal"),
      code,
      rpcCode: rpc?.code ?? null,
      method: client?.method ?? null,
      id: client?.id ?? null,
      commit: commit ?? null,
      issue: issue
        ? {
            rule: issue.rule,
            path: /^[/\w.~-]{0,160}$/.test(issue.path) ? issue.path : null,
          }
        : null,
      details: details ?? null,
      discardPages: client?.discardPages ?? false,
      preset: preset
        ? {
            squadId: preset.squadId ?? null,
            retainedEmptySquad: preset.retainedEmptySquad ?? null,
            entry: preset.entry ?? null,
          }
        : null,
      recovery,
      message,
    },
  };
}

function human(command: string | null, label: string, data: unknown) {
  if (
    object(data) &&
    data.encoding === "base64" &&
    typeof data.content === "string"
  ) {
    const bytes = Buffer.from(data.content, "base64");
    let body: string;
    try {
      body = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
      if (body.includes("\0")) body = `base64: ${data.content}`;
    } catch {
      body = `base64: ${data.content}`;
    }
    return `${label}（${bytes.length} 字节）\n${visible(body)}\n`;
  }
  if (object(data) && data.outcome === "timeout")
    return `${label}：超时，未匹配。\n`;
  const facts: string[] = [];
  const columns = new Map([
    ["id", "ID"],
    ["squadId", "小队"],
    ["name", "名称"],
    ["title", "标题"],
    ["taskId", "任务"],
    ["stageId", "阶段"],
    ["currentStageId", "当前阶段"],
    ["gateId", "门禁"],
    ["submissionId", "提交"],
    ["currentSubmissionId", "当前提交"],
    ["previousSubmissionId", "上次提交"],
    ["executionId", "执行"],
    ["tagId", "标签"],
    ["bulletinId", "公告"],
    ["directiveId", "指令"],
    ["generation", "世代"],
    ["bundleCid", "快照"],
    ["rev", "修订"],
    ["executionRev", "执行修订"],
    ["runtimeId", "运行实例"],
    ["andonRev", "安灯修订"],
    ["contractRev", "合同修订"],
    ["consensusRev", "共识修订"],
    ["version", "版本"],
    ["path", "条目"],
    ["entry", "入口"],
    ["promptPath", "提示词路径"],
    ["ref", "引用"],
    ["squadStatus", "小队状态"],
    ["runtimeStatus", "运行状态"],
    ["status", "状态"],
    ["submissionStatus", "提交状态"],
    ["outcome", "结果"],
    ["condition", "条件"],
    ["priority", "优先级"],
    ["proposer", "提案角色"],
    ["concurrency", "并发"],
    ["concurrencyLimit", "并发上限"],
    ["size", "字节数"],
    ["type", "类型"],
  ]);
  const containers = [
    "pages",
    "items",
    "value",
    "version",
    "result",
    "matched",
    "fact",
    "bindings",
    "definition",
    "stages",
    "gates",
    "reviews",
    "models",
    "files",
    "tags",
    "target",
    "parameters",
    "skills",
  ];
  const scalar = (value: string | number) =>
    visible(String(value)).replaceAll("\n", "\\n");
  function collect(value: unknown, kindLabel?: string) {
    if (Array.isArray(value)) {
      value.forEach((item) => collect(item, kindLabel));
      return;
    }
    if (!object(value)) return;
    if (command === "artifact diff" && typeof value.path === "string") {
      const { kind, path } = value;
      if (kind === "added" || kind === "removed" || kind === "modified")
        facts.push(
          `${{ added: "新增", removed: "删除", modified: "修改" }[kind]}：${scalar(path)}`,
        );
      return;
    }
    const row = [...columns].flatMap(([key, title]) => {
      const field = value[key];
      return typeof field === "string" || typeof field === "number"
        ? [`${title}：${scalar(field)}`]
        : [];
    });
    if (typeof value.kind === "string")
      row.unshift(`${kindLabel ?? "种类"}：${scalar(value.kind)}`);
    if (kindLabel === "阻塞" && typeof value.count === "number")
      row.push(`数量：${value.count}`);
    if (typeof value.activeExecutions === "number")
      row.push(`在途执行：${value.activeExecutions}`);
    if (
      typeof value.submissionStatus === "string" &&
      value.consensusRev === null
    )
      row.push("共识：未达成");
    if (value.currentStageId === null) row.push("当前阶段：无");
    if (value.task && object(value.task)) {
      collect({
        ...value.task,
        currentStageId: value.currentStageId,
        blockers: value.blockers,
      });
      collect(value.activeExecutions);
      return;
    }
    if (Array.isArray(value.blockers) && !value.blockers.length)
      row.push("阻塞：无");
    if (row.length) facts.push(row.join("  "));
    collect(value.blockers, "阻塞");
    if (command === "adapter get") {
      if (Array.isArray(value.capabilities))
        for (const capability of value.capabilities)
          if (typeof capability === "string")
            facts.push(`能力：${scalar(capability)}`);
      collect(value.options);
    }
    if (command === "policy get" || command === "policy put") {
      const binding = (title: string, value: unknown) => {
        if (
          object(value) &&
          typeof value.adapter === "string" &&
          typeof value.model === "string"
        )
          facts.push(
            `${title}  适配器：${scalar(value.adapter)}  模型：${scalar(value.model)}`,
          );
      };
      if (value.defaultBinding === null) facts.push("默认绑定：无");
      else binding("默认绑定", value.defaultBinding);
      if (object(value.roleBindings))
        for (const [role, target] of Object.entries(value.roleBindings))
          binding(`角色：${scalar(role)}`, target);
    }
    for (const key of containers) collect(value[key]);
  }
  collect(data);
  return `${label}：成功。\n${facts.length ? `${facts.join("\n")}\n` : ""}`;
}

export async function run(
  argv: string[],
  env: NodeJS.ProcessEnv,
  io: Io,
  signal: AbortSignal,
  ports: Ports = { connect, read: readInput },
) {
  const connectSource = ports.openSource ?? openSource;
  const machine = argv.some(
    (arg) => arg === "--json" || arg.startsWith("--json="),
  );
  const writeRequests: { method: Method; id: string }[] = [];
  let command: string | null = null;
  let squadId: string | null = null;
  let source: ReturnType<typeof openSource> | undefined;
  let retainSource = false;
  let output: {
    exit: number;
    data: unknown;
    error: ReturnType<typeof failure>["error"] | null;
    label?: string;
  };
  try {
    const local = argv.filter((arg) => arg !== "--json");
    const firstOption = local.findIndex((arg) => arg.startsWith("-"));
    const path = local
      .slice(0, firstOption === -1 ? local.length : firstOption)
      .join(" ");
    const group =
      path && [...commands.keys()].some((key) => key.startsWith(`${path} `));
    if (local.length === 1 && local[0] === "--version") {
      await io.stdout(
        machine
          ? `${JSON.stringify({ schemaVersion: 1, command: null, ok: true, squadId, requests: [], data: { version: "0.0.0" }, error: null })}\n`
          : "silvermoon-cli 0.0.0\n",
      );
      return 0;
    }
    const wantsHelp = local.some((arg) => arg === "-h" || arg === "--help");
    const topic =
      path === "help" ? "" : path.startsWith("help ") ? path.slice(5) : path;
    if (
      wantsHelp ||
      path === "help" ||
      path.startsWith("help ") ||
      !local.length
    ) {
      if (
        topic &&
        !commands.has(topic) &&
        ![...commands.keys()].some((key) => key.startsWith(`${topic} `))
      )
        throw new InputError("未知命令；请查看 --help。");
      command = commands.has(topic) ? topic : null;
      const data = help(topic);
      if (!machine) {
        await io.stdout(data);
        return local.length ? 0 : 2;
      }
      if (!local.length) throw new InputError("缺少命令；请查看 --help。");
      await io.stdout(
        `${JSON.stringify({ schemaVersion: 1, command, ok: true, squadId, requests: [], data: { help: data }, error: null })}\n`,
      );
      return 0;
    }
    const spec = commands.get(path);
    if (!spec)
      throw new InputError(
        group
          ? `缺少动作；请运行 silvermoon-cli ${path} --help。`
          : "未知命令；请查看 --help。",
      );
    command = path;
    const slots = { ...spec.slots, ...globals };
    const entries = parse(
      local
        .slice(path.split(" ").length)
        .concat(argv.filter((arg) => arg === "--json")),
      slots,
    );
    const values = await materialize(
      entries,
      slots,
      io.stdin,
      ports.read,
      signal,
    );
    if (
      spec.squad &&
      !(spec.mode === "import" && values.get("squad") === "new")
    )
      squadId = route(values.text("squad"));
    if (spec.change && !uuid7.test(values.text("generation")))
      throw new InputError("--generation 必须是原观测 UUIDv7。");
    let req = spec.build?.(values);
    const selection: ExportOptions["selection"][number][] = [];
    if (spec.mode === "export") {
      for (const { name, value } of values.items) {
        const kind = assetKinds.find((kind) => kind === name);
        if (kind && typeof value === "string")
          selection.push(
            kind === "wiki" ? { kind, path: value } : { kind, id: value },
          );
      }
      if (!selection.length)
        throw new InputError(
          "至少指定一个 --role、--checker、--template 或 --wiki。",
        );
    }
    if (spec.mode === "import") {
      if (
        squadId === null
          ? !values.has("name") ||
            !values.has("description") ||
            values.has("generation")
          : !values.has("generation") ||
            !uuid7.test(values.text("generation")) ||
            values.has("name") ||
            values.has("description")
      )
        throw new InputError(
          "新队必须指定 --name 与 --description；已有队必须仅指定观测 --generation。",
        );
    }
    signal.throwIfAborted();
    const real = await ports.connect(
      values.has("home") ? values.text("home") : undefined,
      env,
    );
    const transport: Transport = {
      binding: real.binding,
      file: real.file.bind(real),
      subscribe: real.subscribe.bind(real),
      rpc(request, active, serialized) {
        if (
          request.method === "batch"
            ? request.params.mode.kind === "write"
            : actions[request.method].access === "write"
        )
          writeRequests.push({ method: request.method, id: request.id });
        return real.rpc(request, active, serialized);
      },
    };
    const client = createClient({ transport, maxRequestBytes: requestBytes });
    let data: unknown;
    if (spec.mode === "import") {
      source = connectSource(env, signal);
      const target =
        squadId !== null
          ? {
              kind: "existing" as const,
              squadId,
              generation: values.text("generation"),
            }
          : {
              kind: "new" as const,
              name: values.text("name"),
              description: values.text("description"),
            };
      const result = await presetImport(
        client,
        values.text("from"),
        target,
        source,
        signal,
      );
      squadId = result.squadId;
      data = result;
    } else if (spec.mode === "export" && squadId !== null) {
      data = await presetExport(
        client,
        squadId,
        selection,
        values.text("out"),
        () => (source ??= connectSource(env, signal)),
        signal,
      );
    } else if (spec.mode === "wait" && req?.method === "runtime.status") {
      const chosen = values
        .many("condition")
        .flatMap((value) =>
          conditions.filter((condition) => condition === value),
        );
      data = await client.wait({
        ...req.params,
        conditions: chosen,
        timeoutMs: values.number("timeout-ms", 0),
        finalIoMs: 5000,
        signal,
      });
    } else if (spec.mode === "pages" && req) {
      data = await pages(client, req, paging(values).maxPages, signal);
    } else if (req) {
      if (req.method === "task.stage.submission.review") {
        const { squadId, taskId, stageId, submissionId, gateId } = req.params;
        let matches = 0;
        for await (const { items } of client.pages(
          "runtime.attention",
          { squadId, scope: [{ field: "taskId", value: taskId }] },
          { limit: 100, maxPages: 1000, signal },
        )) {
          matches += items.filter(
            (item) =>
              item.kind === "user-review" &&
              item.taskId === taskId &&
              item.stageId === stageId &&
              item.submissionId === submissionId &&
              item.gateId === gateId,
          ).length;
        }
        if (matches !== 1)
          throw new InputError(
            "没有唯一匹配的当前用户评审待办；请重新核对 attention。",
          );
      }
      if (req.method === "wiki.put" && values.has("body")) {
        source = connectSource(env, signal);
        req = {
          ...req,
          params: {
            ...req.params,
            source: await source.upload(
              "wiki",
              new Map([["document", Buffer.from(values.text("body"))]]),
            ),
          },
        };
      }
      // checkRequest binds each method to its validated parameter type.
      const args = [req.method, req.params, { signal }] as Parameters<
        RuntimeClient["call"]
      >;
      const result = await client.call(...args);
      if ("bytes" in result) data = await readFileResult(result);
      else {
        data = result;
        if (
          req.method === "squad.create" &&
          "value" in result &&
          object(result.value) &&
          "id" in result.value &&
          typeof result.value.id === "string"
        )
          squadId = result.value.id;
      }
    } else throw new Error("Command registry handler missing");
    output = { exit: 0, data, error: null, label: spec.label };
  } catch (cause) {
    if (cause instanceof ClientError && cause.preset?.squadId)
      squadId = cause.preset.squadId;
    output = { ...failure(cause, signal), data: null };
    retainSource =
      output.exit === 4 || output.error?.code === "REQUEST_EXPIRED";
  } finally {
    if (source) {
      try {
        await source.close(retainSource);
      } catch {
        await io.stderr(
          "内容暂存释放失败；宿主将按保留期回收。不要据此重做已提交操作。\n",
        );
      }
    }
  }
  if (output.error) {
    const { error } = output;
    const facts = [error.message];
    if (squadId) facts.push(`小队：${squadId}。`);
    else if (
      command === "preset import" &&
      error.method === "squad.create" &&
      error.commit === "unknown"
    )
      facts.push("小队 ID 未知；请先核对建队结果。");
    if (error.id) facts.push(`请求 ID：${error.id}。`);
    if (error.method) facts.push(`方法：${error.method}。`);
    if (error.commit) facts.push(`提交状态：${error.commit}。`);
    if (error.preset?.retainedEmptySquad === true)
      facts.push("已保留新建空队；请核对该小队，不要再次新建。");
    else if (error.preset && error.commit === "unknown")
      facts.push("无法确认已建小队是否仍为空；请只读核对。");
    if (command === "preset import" && error.method === "batch")
      for (const { method, id } of writeRequests)
        if (method === "squad.create") facts.push(`建队请求 ID：${id}。`);
    await io.stderr(`${facts.join(" ")}\n`);
  }
  if (machine)
    await io.stdout(
      `${JSON.stringify({
        schemaVersion: 1,
        command,
        ok: output.exit === 0,
        squadId,
        requests: writeRequests,
        data: output.data,
        error: output.error,
      })}\n`,
    );
  else if (!output.error)
    await io.stdout(human(command, output.label ?? "操作", output.data));
  return output.exit;
}
