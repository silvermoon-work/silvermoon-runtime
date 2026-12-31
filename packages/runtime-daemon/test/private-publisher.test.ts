import { afterEach, expect, test, vi } from "vitest";
import { connectPublicationHome } from "../src/managed-host.js";
import { openPrivatePublisher } from "../src/private-publisher.js";
import { BusinessError } from "../src/rpc.js";

vi.mock("../src/managed-host.js", () => ({
  connectPublicationHome: vi.fn(),
}));

afterEach(() => vi.useRealTimers());

async function fixture() {
  const report = vi.fn();
  const release = vi.fn(async () => {});
  const renew = vi.fn<(ttl: number) => Promise<{ expiresAt: string }>>(
    async () => ({ expiresAt: "" }),
  );
  const read = vi.fn(async () => ({ headCid: "candidate", cursor: "cursor" }));
  const uploadCar = vi.fn(async () => ({ cid: "seed", protectedUntil: "" }));
  const uploadFile = vi.fn(async () => ({ cid: "file", protectedUntil: "" }));
  const unexpected = () => Promise.reject(new Error("unexpected SDK call"));
  const content = {
    snapshot: read,
    inspect: unexpected,
    list: unexpected,
    probe: unexpected,
    commit: unexpected,
  };
  const client = {
    content,
    uploadCar,
    uploadFile,
    downloadCar: unexpected,
    downloadFile: unexpected,
  };
  const create = vi.fn(async () => ({
    client,
    release,
    renew,
  }));
  const active = vi.fn();
  const snapshot = vi.fn(async () => "persistent");
  const connect = vi.mocked(connectPublicationHome);
  connect.mockImplementation(async (input) => {
    input.report = report;
    return {
      identity: {
        homeId: "home",
        rootId: "root",
        deviceId: "device",
        owner: "runtime",
      },
      snapshot,
      head: snapshot,
      assertActive: active,
      content: { ...client, createTemporaryRoot: create },
      revoked: new AbortController().signal,
      stop: async () => {},
      commit: unexpected,
    };
  });
  const publisher = await openPrivatePublisher({
    intent: { kind: "initialize", homeId: "home", initId: "init" },
    factories: { connectManagedHome: unexpected, openLocalContent: unexpected },
    verifyOwner: async () => {},
    report,
  });
  return {
    publisher,
    release,
    renew,
    read,
    uploadCar,
    uploadFile,
    create,
    report,
    active,
    snapshot,
  };
}

test("drafts and readiness use SDK null without uploading a seed", async () => {
  const f = await fixture();
  await f.publisher.verify();
  expect(f.create).not.toHaveBeenCalled();
  await (await f.publisher.draft(null)).release();
  await (await f.publisher.draft("base")).release();
  await f.publisher.verify("temporary-root");
  expect(f.uploadCar).not.toHaveBeenCalled();
  expect(f.create.mock.calls).toEqual([
    [{ cid: null, ttlMs: 300_000 }],
    [{ cid: "base", ttlMs: 300_000 }],
    [{ cid: null, ttlMs: 300_000 }],
  ]);
  expect(f.release).toHaveBeenCalledTimes(3);
  expect(f.renew).not.toHaveBeenCalled();
});

test("revocation during creation releases the acquired root without starting a timer", async () => {
  vi.useFakeTimers();
  const f = await fixture();
  f.active.mockImplementationOnce(() => {
    throw new BusinessError("UNAVAILABLE");
  });
  await expect(f.publisher.draft(null)).rejects.toMatchObject({
    code: "UNAVAILABLE",
  });
  expect(f.release).toHaveBeenCalledTimes(1);
  expect(vi.getTimerCount()).toBe(0);
});

test("a failed release cannot complete handoff or trigger a second SDK release", async () => {
  vi.useFakeTimers();
  const f = await fixture();
  const error = new Error("release failed");
  f.release.mockRejectedValueOnce(error);
  const draft = await f.publisher.draft("base");
  await expect(draft.handoff()).rejects.toBe(error);
  await expect(draft.release()).rejects.toBe(error);
  expect(f.release).toHaveBeenCalledTimes(1);
  expect(vi.getTimerCount()).toBe(0);
});

test("failed renewal invalidates an in-flight candidate and later writes", async () => {
  vi.useFakeTimers();
  const f = await fixture();
  const started = Promise.withResolvers<void>();
  const pending = Promise.withResolvers<Awaited<ReturnType<typeof f.read>>>();
  f.read.mockImplementationOnce(() => {
    started.resolve();
    return pending.promise;
  });
  f.renew.mockRejectedValueOnce(new Error("renew failed"));
  const draft = await f.publisher.draft("base");
  try {
    const candidate = draft.candidate();
    const rejected = expect(candidate).rejects.toMatchObject({
      code: "UNAVAILABLE",
    });
    await started.promise;
    await vi.advanceTimersByTimeAsync(149_999);
    expect(f.renew).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);
    expect(f.renew).toHaveBeenCalledExactlyOnceWith(300_000);
    expect(f.report).toHaveBeenCalledExactlyOnceWith("DEPENDENCY_FAILURE");
    pending.resolve({ headCid: "candidate", cursor: "cursor" });
    await rejected;
    await expect(
      draft.client.uploadFile(Buffer.from("x")),
    ).rejects.toMatchObject({
      code: "UNAVAILABLE",
    });
    expect(f.uploadFile).not.toHaveBeenCalled();
  } finally {
    await draft.release();
  }
});

test.each(["verify", "renew"] as const)(
  "concurrent release drains one in-flight %s without another tick",
  async (phase) => {
    vi.useFakeTimers();
    const f = await fixture();
    const pending = Promise.withResolvers<void>();
    const draft = await f.publisher.draft("base");
    if (phase === "verify")
      f.snapshot.mockImplementationOnce(async () => {
        await pending.promise;
        return "persistent";
      });
    else
      f.renew.mockImplementationOnce(async () => {
        await pending.promise;
        return { expiresAt: "" };
      });
    await vi.advanceTimersByTimeAsync(300_000);
    expect(f.snapshot).toHaveBeenCalledTimes(2);
    expect(f.renew).toHaveBeenCalledTimes(phase === "verify" ? 0 : 1);
    const first = draft.release();
    const second = draft.release();
    expect(f.release).not.toHaveBeenCalled();
    pending.resolve();
    await Promise.all([first, second]);
    await vi.advanceTimersByTimeAsync(300_000);
    expect(f.renew).toHaveBeenCalledExactlyOnceWith(300_000);
    expect(f.release).toHaveBeenCalledTimes(1);
    expect(f.report).not.toHaveBeenCalled();
  },
);

test("ordinary release reports a renewal rejection before releasing the SDK root", async () => {
  vi.useFakeTimers();
  const f = await fixture();
  const pending = Promise.withResolvers<{ expiresAt: string }>();
  f.renew.mockReturnValueOnce(pending.promise);
  const draft = await f.publisher.draft("base");
  await vi.advanceTimersByTimeAsync(150_000);
  expect(f.renew).toHaveBeenCalledExactlyOnceWith(300_000);
  f.release.mockImplementationOnce(async () => {
    expect(f.report).toHaveBeenCalledExactlyOnceWith("DEPENDENCY_FAILURE");
  });
  const first = draft.release();
  const second = draft.release();
  expect(f.release).not.toHaveBeenCalled();
  pending.reject(new Error("renew failed while draining"));
  await Promise.all([first, second]);
  await vi.advanceTimersByTimeAsync(300_000);
  expect(f.renew).toHaveBeenCalledTimes(1);
  expect(f.release).toHaveBeenCalledTimes(1);
});

test("renewal precheck rejection prevents SDK renewal, writes and handoff", async () => {
  vi.useFakeTimers();
  const f = await fixture();
  const draft = await f.publisher.draft("base");
  // Read a candidate before losing the lease, as publication does before pinning.
  await expect(draft.candidate()).resolves.toBe("candidate");
  f.snapshot.mockRejectedValueOnce(new Error("renewal precheck failed"));
  await vi.advanceTimersByTimeAsync(150_000);
  expect(f.report).toHaveBeenCalledExactlyOnceWith("DEPENDENCY_FAILURE");
  expect(f.renew).not.toHaveBeenCalled();
  await expect(draft.candidate()).rejects.toMatchObject({
    code: "UNAVAILABLE",
  });
  await expect(draft.client.uploadFile(Buffer.from("x"))).rejects.toMatchObject(
    {
      code: "UNAVAILABLE",
    },
  );
  await expect(draft.handoff()).rejects.toMatchObject({ code: "UNAVAILABLE" });
  expect(f.uploadFile).not.toHaveBeenCalled();
  expect(f.release).toHaveBeenCalledTimes(1);
  expect(vi.getTimerCount()).toBe(0);
});
