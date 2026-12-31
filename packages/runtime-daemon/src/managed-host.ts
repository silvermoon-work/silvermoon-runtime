import { userInfo } from "node:os";
import { isAbsolute } from "node:path";
import { canonical } from "./gateway.js";
import type { Change, Draft, RootClient } from "./private-publisher.js";
import { BusinessError, record } from "./rpc.js";

type HomeIdentity = {
  owner: "runtime" | "local";
  homeId: string;
  deviceId: string;
  rootId: string;
};
export type Identity = Readonly<HomeIdentity & { owner: "runtime" }>;
export type OpenIntent =
  | { kind: "initialize"; homeId: string; initId: string }
  | { kind: "resume"; expected: Identity };

type Binding = {
  readonly identity: HomeIdentity;
  snapshot(): Promise<{
    rootId: string;
    headCid: string;
    expiresAt: string | null;
    cursor: string;
  }>;
  commit(input: { expectedHead: string; changes: Change[] }): Promise<unknown>;
  release(): Promise<void>;
};
type ManagedHomeClient = {
  initialize(homeId: string, initId: string): Promise<Binding>;
  resume(expected: Identity): Promise<Binding>;
  close(): void;
};
export type LocalContentPort = Pick<
  RootClient,
  "downloadCar" | "downloadFile" | "uploadCar" | "uploadFile"
> & {
  content: Pick<RootClient["content"], "inspect" | "list" | "probe">;
  createTemporaryRoot(input: {
    cid: string | null;
    ttlMs: number;
  }): Promise<Draft>;
};
type Endpoint = { endpoint: string; stateDir: string; stateHash: string };
type Status = Endpoint & {
  workbenchRunId: string;
  deviceId: string;
  kernel: { abiVersion: string; deviceId: string; cursor: string } | null;
  shutdownFence: boolean;
};
export type HostFactories = {
  connectManagedHome(): Promise<ManagedHomeClient>;
  openLocalContent(): Promise<{
    content: LocalContentPort;
    verify(): Promise<Status>;
  }>;
};

function sameEndpoint(a: Endpoint, b: Endpoint) {
  return (
    a.endpoint === b.endpoint &&
    a.stateDir === b.stateDir &&
    a.stateHash === b.stateHash
  );
}

function localEndpoint(endpoint: string) {
  return process.platform === "win32"
    ? /^\\\\\.\\pipe\\ipab-host-[a-f0-9]+-[a-f0-9]+$/.test(endpoint)
    : isAbsolute(endpoint) && !endpoint.startsWith("//");
}

export function managedHostFactories(
  service: {
    connectManagedHome: HostFactories["connectManagedHome"];
    resolveManagedHomeScope(
      account: string,
      env: NodeJS.ProcessEnv,
      choose: false,
    ): Promise<{ endpoint: Endpoint }>;
  },
  hostClient: {
    L1IpcClient: new (options: { stateDir: string }) => {
      readonly endpoint: string;
      readonly localContent: { readonly private: LocalContentPort };
      hostStatus(): Promise<Status>;
    };
  },
): HostFactories {
  const selected = async () =>
    (
      await service.resolveManagedHomeScope(
        userInfo().homedir,
        process.env,
        false,
      )
    ).endpoint;
  return {
    connectManagedHome: () => service.connectManagedHome(),
    async openLocalContent() {
      const location = await selected();
      const client = new hostClient.L1IpcClient({
        stateDir: location.stateDir,
      });
      const content = client.localContent.private;
      if (typeof content?.createTemporaryRoot !== "function")
        throw new BusinessError("UNAVAILABLE");
      const fixed = <T extends { target: { root: string | null } }>(
        input: T,
      ) => {
        if (!input.target.root) throw new BusinessError("UNAVAILABLE");
        return input;
      };
      return {
        content: {
          content: {
            inspect: (input) => content.content.inspect(fixed(input)),
            list: (input) => content.content.list(fixed(input)),
            probe: (input) => content.content.probe(input),
          },
          downloadCar: (input) => content.downloadCar(fixed(input)),
          downloadFile: (input) => content.downloadFile(fixed(input)),
          uploadCar: (bytes) => content.uploadCar(bytes),
          uploadFile: (bytes) => content.uploadFile(bytes),
          createTemporaryRoot: (input) => content.createTemporaryRoot(input),
        },
        async verify() {
          if (
            !localEndpoint(location.endpoint) ||
            client.endpoint !== location.endpoint ||
            !sameEndpoint(location, await selected())
          )
            throw new BusinessError("UNAVAILABLE");
          const status = await client.hostStatus();
          if (!sameEndpoint(location, status))
            throw new BusinessError("UNAVAILABLE");
          return status;
        },
      };
    },
  };
}

export const validHomeId = (id: string) => /^[a-zA-Z0-9_-]{1,128}$/.test(id);
const nonempty = (value: unknown): value is string =>
  typeof value === "string" && value.trim().length > 0;
const boot = (cursor: string) => {
  const end = cursor.lastIndexOf(":");
  if (end < 1 || !/^(?:0|[1-9]\d*)$/.test(cursor.slice(end + 1)))
    throw new BusinessError("UNAVAILABLE");
  return cursor.slice(0, end);
};

export function stableIdentity(value: unknown, homeId: string): Identity {
  if (
    !record(value) ||
    Object.keys(value).length !== 4 ||
    !validHomeId(homeId) ||
    value.owner !== "runtime" ||
    value.homeId !== homeId ||
    !nonempty(value.deviceId) ||
    !nonempty(value.rootId) ||
    value.rootId === "main"
  )
    throw new BusinessError("UNAVAILABLE");
  return Object.freeze({
    owner: "runtime",
    homeId,
    deviceId: value.deviceId,
    rootId: value.rootId,
  });
}

export function decodeBinding(encoded: string, homeId: string): Identity {
  const value: unknown = JSON.parse(encoded);
  if (!Array.isArray(value) || value.length !== 2 || value[0] !== homeId)
    throw new BusinessError("UNAVAILABLE");
  if (nonempty(value[1]) && canonical(value) === encoded)
    throw new Error("PUBLICATION_BINDING_MIGRATION_REQUIRED");
  const expected = stableIdentity(value[1], homeId);
  if (canonical([homeId, expected]) !== encoded)
    throw new BusinessError("UNAVAILABLE");
  return expected;
}

export async function connectPublicationHome(input: {
  intent: OpenIntent;
  factories: HostFactories;
  verifyOwner(): Promise<void>;
  report(code: "DEPENDENCY_FAILURE"): void;
}) {
  const { intent, factories, verifyOwner, report } = input;
  let client: ManagedHomeClient | undefined;
  let binding: Binding | undefined;
  const revoked = new AbortController();
  let inactive = false;
  let clientClosed = false;
  let closing: Promise<void> | undefined;
  function closeClient() {
    if (clientClosed) return;
    clientClosed = true;
    client?.close();
  }
  function stop() {
    inactive = true;
    return (closing ??= (async () => {
      try {
        await binding?.release();
      } finally {
        closeClient();
      }
    })());
  }
  function assertActive() {
    if (inactive) throw new BusinessError("UNAVAILABLE");
  }
  try {
    await verifyOwner();
    client = await factories.connectManagedHome();
    const port = await factories.openLocalContent();
    if (typeof port.content.createTemporaryRoot !== "function")
      throw new BusinessError("UNAVAILABLE");
    async function status() {
      const value = await port.verify();
      if (
        !localEndpoint(value.endpoint) ||
        !isAbsolute(value.stateDir) ||
        !value.stateHash ||
        !value.workbenchRunId ||
        !value.deviceId ||
        value.kernel?.abiVersion !== "2.0.0" ||
        value.kernel.deviceId !== value.deviceId ||
        value.shutdownFence
      )
        throw new BusinessError("UNAVAILABLE");
      return { ...value, kernelBoot: boot(value.kernel.cursor) };
    }
    const before = await status();
    if (
      intent.kind === "resume" &&
      intent.expected.deviceId !== before.deviceId
    )
      throw new BusinessError("UNAVAILABLE");
    const active = (binding = await (intent.kind === "initialize"
      ? client.initialize(intent.homeId, intent.initId)
      : client.resume(intent.expected)));
    const homeId =
      intent.kind === "initialize" ? intent.homeId : intent.expected.homeId;
    const identity = stableIdentity(active.identity, homeId);
    const encoded = canonical([homeId, identity]);
    if (
      identity.deviceId !== before.deviceId ||
      (intent.kind === "resume" &&
        encoded !== canonical([homeId, intent.expected]))
    )
      throw new BusinessError("UNAVAILABLE");
    async function check(read: () => Promise<string>) {
      assertActive();
      try {
        if (canonical([homeId, active.identity]) !== encoded)
          throw new BusinessError("UNAVAILABLE");
        const head = await read();
        assertActive();
        return head;
      } catch {
        if (!inactive) {
          inactive = true;
          revoked.abort();
          closeClient();
          report("DEPENDENCY_FAILURE");
        }
        throw new BusinessError("UNAVAILABLE");
      }
    }
    async function bindingHead() {
      const root = await active.snapshot();
      if (
        root.rootId !== identity.rootId ||
        root.expiresAt !== null ||
        !nonempty(root.headCid) ||
        boot(root.cursor) !== before.kernelBoot
      )
        throw new BusinessError("UNAVAILABLE");
      return root.headCid;
    }
    const snapshot = () =>
      check(async () => {
        await verifyOwner();
        const now = await status();
        if (
          !sameEndpoint(before, now) ||
          before.workbenchRunId !== now.workbenchRunId ||
          before.kernelBoot !== now.kernelBoot ||
          now.deviceId !== identity.deviceId
        )
          throw new BusinessError("UNAVAILABLE");
        return bindingHead();
      });
    await snapshot();
    return {
      identity,
      snapshot,
      head: () => check(bindingHead),
      stop,
      assertActive,
      content: port.content,
      revoked: revoked.signal,
      commit(input: { expectedHead: string; changes: Change[] }) {
        assertActive();
        return active.commit(input);
      },
    };
  } catch (error) {
    report("DEPENDENCY_FAILURE");
    await stop().catch(() => report("DEPENDENCY_FAILURE"));
    if (error instanceof BusinessError) throw error;
    throw new BusinessError("UNAVAILABLE");
  }
}
