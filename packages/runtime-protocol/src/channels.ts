import { eventSchema } from "./actions.js";
import { checkData, fail, read } from "./check.js";
import { actions } from "./registry.js";
import type { Request } from "./registry.js";

export function checkEvent(input: unknown) {
  const data = checkData(input);
  return data.ok ? read(eventSchema, input) : data;
}

export function checkFile(request: Request, input: unknown) {
  const action = actions[request.method];
  let path: string, range, schema;
  if (request.method === "wiki.get" || request.method === "artifact.read") {
    ({ path, range } = request.params);
    schema = actions[request.method].success;
  } else if (
    (request.method === "role.get" ||
      request.method === "template.get" ||
      request.method === "checker.get") &&
    request.params.read.kind === "file" &&
    action.file
  ) {
    path = request.params.read.path;
    range = { kind: "all" } as const;
    schema = action.file;
  } else {
    return fail("channel.file", "", "此请求没有文件成功通道");
  }
  const data = checkData(input);
  if (!data.ok) return data;
  const meta = read(schema, input);
  if (!meta.ok) return meta;
  const { offset, length, size } = meta.value;
  if (meta.value.path !== path)
    return fail("file.path", "/path", "元数据路径与请求不匹配");
  if (offset > size || length > size - offset)
    return fail("file.range", "/length", "范围超出文件声明大小");
  const expectedOffset = range.kind === "all" ? 0 : range.offset;
  const expectedLength = range.kind === "all" ? size : range.length;
  if (offset !== expectedOffset)
    return fail("file.range", "/offset", "偏移与请求不匹配");
  if (length !== expectedLength)
    return fail("file.range", "/length", "长度与请求不匹配");
  return meta;
}
