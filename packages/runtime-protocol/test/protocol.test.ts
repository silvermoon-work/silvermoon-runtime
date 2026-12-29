import { describe, expect, test } from "vitest";
import {
  actions,
  checkCaller,
  checkEvent,
  checkFile,
  checkProtocolError,
  checkRequest,
  checkResponse,
  checkTime,
  checkTransport,
  matchResponses,
  uuidTime,
} from "../src/index.js";
import {
  matrix,
  vectors,
  id,
  squadId,
  generation,
  request,
} from "./fixtures/actions.js";

describe("AC-3/4/5: P §1、§3–11", () => {
  test.each(matrix)(
    "$id $method",
    ({ id: number, method, actors, domain, scope, access }) => {
      const vector = vectors[method];
      if (!vector) throw new Error(`缺少向量 ${number}`);
      const action = actions[method as keyof typeof actions];
      expect(action).toMatchObject({ number, method, actors, scope, access });
      expect(action.batch?.domain ?? null).toBe(domain);
      const input = request(method, vector.params);
      const checked = checkRequest(input);
      expect(checked).toEqual({ ok: true, value: input });
      if (!checked.ok) throw new Error(checked.issue.path);
      const response = { jsonrpc: "2.0", id, result: vector.result };
      if (vector.channel === "file")
        expect(checkFile(checked.value, vector.result).ok).toBe(true);
      else if (vector.channel === "sse")
        expect(checkEvent(vector.result).ok).toBe(true);
      else
        expect(checkResponse(checked.value, response)).toEqual({
          ok: true,
          value: response,
        });
      expect(
        checkResponse(checked.value, {
          ...response,
          result: { unexpected: null },
        }).ok,
      ).toBe(false);
      expect(
        checkResponse(checked.value, {
          jsonrpc: "2.0",
          id,
          error: {
            code: -32010,
            message: "无效",
            data: { code: "INVALID_ARGUMENT", message: "无效", details: {} },
          },
        }).ok,
      ).toBe(true);
      expect(
        checkRequest(request(method, { ...vector.params, actor: "Assistant" })),
      ).toMatchObject({
        ok: false,
        issue: { rule: "schema.extra", path: "/params/actor" },
      });
      if (scope === "home") {
        expect(
          checkRequest(request(method, { ...vector.params, squadId })).ok,
        ).toBe(false);
      } else {
        const { squadId: route, ...rest } = vector.params;
        expect(route).toBe(squadId);
        for (const params of [
          rest,
          { ...rest, squadId: null },
          { ...rest, squadId: "x" },
        ]) {
          expect(checkRequest(request(method, params)).ok).toBe(false);
        }
      }
      for (const actor of ["Assistant", "Worker", "Observer"] as const) {
        const result = checkCaller(checked.value, { actor });
        if (!actors.includes(actor))
          expect(result).toMatchObject({ issue: { rule: "caller.actor" } });
        else if (scope === "squad" || actor === "Observer") {
          expect(result).toMatchObject({ issue: { rule: "context.required" } });
        } else expect(result.ok).toBe(true);
      }
    },
  );
});

test("AC-6: 48 位时间、时效边界和独立协议错误", () => {
  const time = Number.parseInt("01952cb34272", 16);
  expect(uuidTime(id.toUpperCase())).toBe(time);
  expect(uuidTime(id.replace("-7fc2-", "-4fc2-"))).toBeNull();
  const write = checkRequest(
    request("squad.setName", { squadId, generation, name: "研发" }),
  );
  if (!write.ok) throw new Error(write.issue.path);
  for (const [nowMs, ok] of [
    [time - 5, true],
    [time - 6, false],
    [time + 9, true],
    [time + 10, false],
  ] as const) {
    expect(
      checkTime(write.value, { nowMs, ttlMs: 10, futureSkewMs: 5 }).ok,
    ).toBe(ok);
  }
  expect(
    checkProtocolError({
      jsonrpc: "2.0",
      id: null,
      error: { code: -32700, message: "解析" },
    }).ok,
  ).toBe(true);
  expect(
    checkProtocolError({
      jsonrpc: "2.0",
      id: null,
      error: { code: -32602, message: "参数" },
    }).ok,
  ).toBe(false);
});

test("AC-7: 数组按 ID 关联；业务批禁止跨域", () => {
  const other = id.replace(/2$/, "3");
  const read = request("squad.get", { squadId });
  const tags = { ...request("tag.get", vectors["tag.get"]?.params), id: other };
  const checked = checkTransport([read, { ...read, id: null }, tags]);
  expect(checked).toMatchObject({
    ok: true,
    value: [{ ok: true }, { ok: false }, { ok: true }],
  });
  const valid = [checkRequest(read), checkRequest(tags)].flatMap((item) =>
    item.ok ? [item.value] : [],
  );
  const one = { jsonrpc: "2.0", id, result: vectors["squad.get"]?.result };
  const two = { jsonrpc: "2.0", id: other, result: vectors["tag.get"]?.result };
  expect(matchResponses(valid, [two, one])).toMatchObject({
    ok: true,
    value: {
      matched: [
        { ok: true, value: { id } },
        { ok: true, value: { id: other } },
      ],
    },
  });
  expect(
    checkRequest(
      request("batch", {
        squadId,
        mode: { kind: "read", snapshot: { kind: "latest" } },
        operations: [
          { method: "squad.get", params: {} },
          {
            method: "tag.get",
            params: {
              tagId: "estimate",
              filter: [],
              page: { limit: 1, cursor: null },
            },
          },
        ],
      }),
    ),
  ).toMatchObject({
    ok: false,
    issue: { rule: "batch.domain", path: "/params/operations/1/method" },
  });
});

test("AC-8: 独立事件通道拒绝业务数据", () => {
  expect(
    checkEvent({ event: "runtime", data: { runtimeId: "r1", rev: 0 } }).ok,
  ).toBe(true);
  expect(
    checkEvent({ event: "runtime", data: { runtimeId: "r1", rev: -1 } }).ok,
  ).toBe(false);
  expect(
    checkEvent({ event: "bundle", data: { cid: "bafy-example", generation } })
      .ok,
  ).toBe(false);
});
