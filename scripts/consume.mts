import type { Params, Request } from "@silvermoon-ai/runtime-protocol";

const params: Params<"squad.list"> = { page: { limit: 1, cursor: null } };
export const request: Request = {
  jsonrpc: "2.0",
  id: "01952cb3-4272-7fc2-8daa-45c5db338942",
  method: "squad.list",
  params,
};
// @ts-expect-error 游标必须显式给出
export const missing: Params<"squad.list"> = { page: { limit: 1 } };
export const routed: Params<"adapter.get"> = {
  id: "a1",
  model: null,
  // @ts-expect-error Home 请求禁止指定小队
  squadId: "s1",
};
