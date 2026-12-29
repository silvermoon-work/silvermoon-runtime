import type { Params, Request } from "@silvermoon-ai/runtime-protocol";
import type {
  FileRead,
  RuntimeClient,
  Subscription,
} from "@silvermoon-ai/runtime-client";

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

export async function sdkTypes(
  client: RuntimeClient,
  file: Params<"role.get">,
) {
  const feed: Subscription = await client.call("runtime.subscribe", {
    squadId: "s",
  });
  if (file.read.kind === "file") {
    const stream: FileRead = await client.call("role.get", {
      ...file,
      read: file.read,
    });
    await stream.close();
  }
  // @ts-expect-error Squad actions require the explicit target.
  await client.call("runtime.subscribe", {});
  // @ts-expect-error A write intent cannot be acquired for a read.
  client.prepareWrite("squad.list", params);
  // @ts-expect-error Method and parameters must agree.
  await client.call("task.list", params);
  // @ts-expect-error JSON results are not streams.
  const invalid: FileRead = await client.call("squad.list", params);
  return { feed, invalid };
}
