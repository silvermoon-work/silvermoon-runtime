import type { z } from "zod";
import { ordinary } from "./actions.js";
import { batch } from "./batch.js";
import { own } from "./check.js";

const registry = { ...ordinary, batch };
export type Method = keyof typeof registry;
export type Params<M extends Method> = z.output<(typeof registry)[M]["params"]>;
export type Result<M extends Method> = z.output<
  (typeof registry)[M]["success"]
>;
export type Request = {
  [M in Method]: { jsonrpc: "2.0"; id: string; method: M; params: Params<M> };
}[Method];

type Pending = {
  id: string;
  source: string;
  methods: readonly Method[] | "all";
  fields: string;
  constraint: string;
  provisional: string;
  owner: string;
  exit: string;
};

export const pendingDecisions = [
  {
    id: "wire-errors",
    source: "P §2.4、§4",
    methods: "all",
    fields: "error.code、details、Core 错误扩展",
    constraint: "标准错误与业务错误分离，不吞未知 Core 码",
    provisional: "-32010 至 -32018、封闭详情与批位置",
    owner: "协议评审 / Core",
    exit: "确认整数、详情及 Core 码表，锁定对照向量",
  },
  {
    id: "retry-and-limits",
    source: "P §2.2、§2.3、§2.5、§4",
    methods: "all",
    fields: "规范化、TTL、偏差、批大小、分页、范围、文本上限",
    constraint: "参数来自可信 Home，24 小时仅建议",
    provisional: "无默认时效或业务配额；数值限制为 JSON 安全整数",
    owner: "Home / Runtime",
    exit: "确定规范化与配额并验证持久回执",
  },
  {
    id: "read-and-slots",
    source: "P §2.3、§4",
    methods: "all",
    fields: "读包装、ID 及修订编码、批结果",
    constraint: "区分 Core 和扩展；原位置返回",
    provisional:
      "读 value 包装、generation UUIDv7、修订安全整数、带值 Core 写槽可空",
    owner: "协议评审 / Core",
    exit: "与 Core 的同批查询和线格式对照",
  },
  {
    id: "core-views",
    source: "P §2.3、§5–8、§10–11",
    methods: [
      "task.list",
      "task.get",
      "task.create",
      "task.activate",
      "task.deactivate",
      "task.close",
      "task.stage.list",
      "task.stage.insert",
      "task.stage.remove",
      "task.stage.gate.add",
      "task.stage.gate.remove",
      "task.stage.submission.list",
      "task.stage.submission.get",
      "task.stage.submission.propose",
      "task.stage.submission.review",
      "task.resolveAndon",
      "artifact.list",
      "artifact.diff",
      "execution.list",
      "execution.get",
      "runtime.status",
      "runtime.attention",
      "batch",
    ],
    fields:
      "GateSpec、TaskSummary、StageView、SubmissionSummary/View、ExecutionSummary/View、FileEntry/Change、blockers、diagnostics 与空态枚举",
    constraint: "仅披露授权投影；技术错误不是业务失败",
    provisional: "schema.ts、views.ts 中的封闭候选；空修订/前驱用 null",
    owner: "Core / Runtime",
    exit: "逐字段联调并锁定样例",
  },
  {
    id: "assets",
    source: "P §2.3、§2.7、§4",
    methods: [
      "role.list",
      "role.get",
      "role.put",
      "role.remove",
      "template.list",
      "template.get",
      "template.put",
      "template.remove",
      "checker.list",
      "checker.get",
      "checker.put",
      "checker.remove",
      "wiki.list",
      "wiki.get",
      "wiki.put",
      "wiki.remove",
      "wiki.move",
      "batch",
    ],
    fields: "RoleInfo、TemplateInfo、CheckerInfo、冻结引用、CID",
    constraint: "按类型匹配，不授予访问权",
    provisional:
      "带类型前缀的冻结引用，CID 暂作不透明非空值，固定详情及文件清单",
    owner: "IPAB / Runtime",
    exit: "确认存储编码、路径授权和资源清单",
  },
  {
    id: "adapter-discovery",
    source: "P §3、§9；A §3–5",
    methods: [
      "squad.list",
      "adapter.list",
      "adapter.get",
      "policy.get",
      "policy.put",
    ],
    fields: "运行状态、能力、选项、诊断投影",
    constraint: "未探测不等于不可用；未知发现字段显式 null",
    provisional: "状态枚举及封闭发现 DTO，不翻译 ACP 线协议",
    owner: "Runtime",
    exit: "验证真实发现投影与策略绑定",
  },
  {
    id: "channels",
    source: "P §2.2、§2.3、§11",
    methods: [
      "wiki.get",
      "artifact.read",
      "role.get",
      "template.get",
      "checker.get",
      "runtime.subscribe",
    ],
    fields: "File、SSE/文件握手",
    constraint: "字节与事件独立，无虚构 JSON 成功",
    provisional:
      "文件元数据 path/size/offset/length，Wiki 另有 ref；不规定握手",
    owner: "协议评审 / Runtime",
    exit: "联合传输实现确认关联与握手",
  },
  {
    id: "integration",
    source: "P §2.6、§2.7、§4、§13；A §2、§6",
    methods: "all",
    fields:
      "临时根、CAS、冻结、权限、隔离、恢复、立即执行、复合编排、Observer 正文、进程/线程及卸载策略",
    constraint: "未开放动作不导出；包不执行副作用",
    provisional: "仅校验契约及显式可信事实",
    owner: "IPAB / Core / Runtime",
    exit: "后续设计审批并验证真实提交、隔离及恢复",
  },
] as const satisfies readonly Pending[];

type Registry = {
  readonly [M in Method]: (typeof registry)[M] & {
    readonly pending: readonly string[];
  };
};
export const actions = Object.freeze(
  Object.fromEntries(
    Object.values(registry).map((action) => [
      action.method,
      Object.freeze({
        ...action,
        pending: Object.freeze(
          pendingDecisions
            .filter(
              (item) =>
                item.methods === "all" ||
                item.methods.some((method) => method === action.method),
            )
            .map(({ id }) => id),
        ),
      }),
    ]),
  ),
) as Registry;
export const isMethod = (value: string): value is Method => own(actions, value);
