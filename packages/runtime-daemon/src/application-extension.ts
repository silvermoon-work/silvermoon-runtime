import { actions, checkTagValue } from "@silvermoon-ai/runtime-protocol";
import type { Params, Request, Result } from "@silvermoon-ai/runtime-protocol";
import { children } from "./application-core.js";
import {
  bind,
  compare,
  Content,
  remove,
  safeId,
  safePath,
  subtree,
} from "./application-content.js";
import { canonical, type Call } from "./gateway.js";
import type { Change } from "./private-publisher.js";
import { BusinessError, record } from "./rpc.js";

type Asset = "role" | "template" | "checker";
type Target = Params<"tag.set">["target"];
type TagFilter = Params<"wiki.list">["filter"][number]["value"];
type Value = Params<"tag.set">["value"];
type Binding = { target: Target; value: Value };
type Definition = Pick<
  Params<"tag.create">,
  "type" | "description" | "options"
> & { id: string };
type Tag = { cid: string; definition: Definition; bindings: Binding[] };
type TagIndex = {
  entries: Tag[];
  targets: Map<string, { tagId: string; value: Value }[]>;
};
export type TagCache = Map<string, TagIndex>;
type ListPage = Params<"tag.get">["page"];
type Version = { generation: string; bundleCid: string };
type AssetLocation = { id: string; cid: string; path: string; ref: string };
type AssetView =
  | Result<"role.get">["value"]
  | Result<"template.get">["value"]
  | Result<"checker.get">["value"];

const targetKey = (target: Target) =>
  target.kind === "wiki" ? target.path : target.id;
const equalTarget = (left: Target, right: Target) =>
  left.kind === right.kind && targetKey(left) === targetKey(right);
const targetPath = (target: Exclude<Target, { kind: "task" }>) =>
  target.kind === "wiki"
    ? `/wiki/${safePath(target.path)}`
    : `/${target.kind}s/${safeId(target.id)}`;
export const ref = (
  kind: Asset | "wiki",
  scope: string,
  id: string,
  cid: string,
) => `${kind}:${scope}.${Buffer.from(id).toString("base64url")}.${cid}`;

function parseRef(kind: Asset, scope: string, value: string) {
  const [bound, key, cid, extra] = value.slice(kind.length + 1).split(".");
  if (
    !value.startsWith(`${kind}:`) ||
    bound !== scope ||
    !key ||
    !cid ||
    extra !== undefined
  )
    throw new BusinessError("NOT_FOUND");
  const id = safeId(Buffer.from(key, "base64url").toString("utf8"));
  if (ref(kind, scope, id, cid) !== value) throw new BusinessError("NOT_FOUND");
  return { id, cid };
}

export class Extensions {
  #tags: Promise<TagIndex> | undefined;
  #paths: string[] = [];
  readonly scope: string;

  constructor(
    readonly content: Content,
    readonly call: Call,
    readonly version: () => Version,
    readonly source: () => string,
    readonly page: <T>(
      items: readonly T[],
      page: ListPage,
      request: Request,
    ) => { items: T[]; next: string | null },
    readonly visible: (target: Target) => boolean,
    readonly taskExists: (id: string, backlogOnly: boolean) => Promise<boolean>,
    readonly tagCache: TagCache,
  ) {
    this.scope =
      "squadId" in call.request.params ? call.request.params.squadId : "";
  }

  #ref(kind: Asset | "wiki", id: string, cid: string) {
    return ref(kind, this.scope, id, cid);
  }

  async tags() {
    return (await (this.#tags ??= this.#loadTags())).entries;
  }

  async #loadTags(): Promise<TagIndex> {
    const root = await this.content.stat("/tags");
    if (!root) return { entries: [], targets: new Map() };
    const key = canonical([this.scope, root.cid]);
    const prior = this.tagCache.get(key);
    if (prior) return prior;
    const entries = [];
    for (const { name, cid, kind } of await this.content.list("/tags")) {
      if (kind !== "file" || !name.endsWith(".json"))
        throw new BusinessError("UNAVAILABLE");
      const raw = await this.content.json(`/tags/${name}`);
      if (!record(raw) || !record(raw["bindings"]))
        throw new BusinessError("UNAVAILABLE");
      const { bindings: stored, ...definitionFields } = raw;
      const initial = Object.entries(stored as Record<string, unknown>).flatMap(
        ([kind, values]) => {
          if (!record(values)) throw new BusinessError("UNAVAILABLE");
          return Object.entries(values).map(([id, value]) => ({
            target: kind === "wiki" ? { kind, path: id } : { kind, id },
            value,
          }));
        },
      );
      const parsed = actions["tag.get"].success.safeParse({
        ...this.version(),
        value: {
          definition: definitionFields,
          bindings: { items: initial, next: null },
        },
      });
      if (!parsed.success) throw new BusinessError("UNAVAILABLE");
      const {
        definition,
        bindings: { items: bindings },
      } = parsed.data.value;
      if (
        `${definition.id}.json` !== name ||
        bindings.some(({ value }) => !checkTagValue(definition, value).ok) ||
        new Set(bindings.map(({ target }) => canonical(target))).size !==
          bindings.length
      )
        throw new BusinessError("UNAVAILABLE");
      entries.push({ cid, definition, bindings });
    }
    const targets: TagIndex["targets"] = new Map();
    for (const { definition, bindings } of entries)
      for (const { target, value } of bindings) {
        const identity = canonical(target);
        const labels = targets.get(identity) ?? [];
        labels.push({ tagId: definition.id, value });
        targets.set(identity, labels);
      }
    const next = { entries, targets };
    if (this.tagCache.size >= 8) {
      const oldest = this.tagCache.keys().next();
      if (!oldest.done) this.tagCache.delete(oldest.value);
    }
    this.tagCache.set(key, next);
    return next;
  }

  async #save(tag: Omit<Tag, "cid">, prior?: string) {
    const path = `/tags/${safeId(tag.definition.id)}.json`;
    const groups = new Map<string, [string, Value][]>();
    for (const { target, value } of tag.bindings) {
      const entries = groups.get(target.kind) ?? [];
      entries.push([targetKey(target), value]);
      groups.set(target.kind, entries);
    }
    const bindings = Object.fromEntries(
      [...groups]
        .sort(([a], [b]) => compare(a, b))
        .map(([kind, group]) => [
          kind,
          Object.fromEntries(group.sort(([a], [b]) => compare(a, b))),
        ]),
    );
    return bind(
      path,
      await this.content.upload({ ...tag.definition, bindings }),
      prior,
    );
  }

  async #migrate(
    match: (target: Target) => boolean,
    migrate?: (target: Target) => Target,
  ) {
    const changes: Change[] = [];
    for (const { definition, bindings, cid } of await this.tags()) {
      if (!bindings.some(({ target }) => match(target))) continue;
      const next = bindings.flatMap((binding) =>
        !match(binding.target)
          ? [binding]
          : migrate
            ? [{ ...binding, target: migrate(binding.target) }]
            : [],
      );
      changes.push(await this.#save({ definition, bindings: next }, cid));
    }
    return changes;
  }

  async tagsOf(target: Target) {
    const index = await (this.#tags ??= this.#loadTags());
    return index.targets.get(canonical(target)) ?? [];
  }

  async matches(target: Target, filters: readonly TagFilter[]) {
    if (!filters.length) return true;
    const tags = await this.tagsOf(target);
    return filters.every((filter) =>
      tags.some(
        ({ tagId, value }) =>
          tagId === filter.tagId &&
          (filter.kind === "present" || filter.value === value),
      ),
    );
  }

  async #change(changes: Change[]) {
    await this.content.write(changes);
    this.#tags = undefined;
  }

  #touch(...paths: string[]) {
    if (
      paths.some((path) =>
        this.#paths.some(
          (prior) => subtree(path, prior) || subtree(prior, path),
        ),
      )
    )
      throw new BusinessError("INVALID_ARGUMENT");
    this.#paths.push(...paths);
  }

  async #wikiParent(path: string) {
    let parent = "/wiki";
    for (const part of path.split("/").slice(0, -1)) {
      parent += `/${part}`;
      const entry = await this.content.stat(parent);
      if (!entry) return;
      if (entry.kind !== "directory")
        throw new BusinessError("INVALID_ARGUMENT");
    }
  }

  async asset(kind: Asset, value: string): Promise<AssetLocation> {
    const { id, cid } = parseRef(kind, this.scope, value);
    if (!this.visible({ kind, id })) throw new BusinessError("FORBIDDEN");
    const path = `/${kind}s/${id}`;
    if ((await this.content.stat(path))?.cid === cid)
      return { id, cid, path, ref: value };
    const request = this.call.request;
    if (
      kind === "checker" &&
      request.method === "checker.get" &&
      request.params.snapshot.kind === "fixed"
    ) {
      const frozen = `/frozen/checkers/${id}/${safeId(cid)}`;
      if (
        (await this.content.stat(frozen))?.cid === cid &&
        (await this.content.stat("/templates"))?.kind === "directory"
      ) {
        for (const { name } of await this.content.list("/templates")) {
          if (!this.visible({ kind: "template", id: name })) continue;
          const template = `/templates/${safeId(name)}`;
          if (
            (await this.content.stat(`${template}/.checkers/${id}`))?.cid !==
            cid
          )
            continue;
          const info = await this.#info("template", name, template);
          if (
            "stages" in info &&
            info.stages.some(({ gates }) =>
              gates.some(
                (gate) => gate.kind === "check" && gate.checkerRef === value,
              ),
            )
          )
            return { id, cid, path: frozen, ref: value };
        }
      }
    }
    throw new BusinessError("NOT_FOUND");
  }

  async #info(kind: Asset, id: string, path: string): Promise<AssetView> {
    const entry = await this.content.json(`${path}/asset.json`);
    if (
      !record(entry) ||
      entry["id"] !== id ||
      entry["kind"] !== kind ||
      !Array.isArray(entry["files"])
    )
      throw new BusinessError("INVALID_ARGUMENT");
    const manifestFiles = new Map<string, number>();
    for (const item of entry["files"]) {
      if (
        !record(item) ||
        typeof item["path"] !== "string" ||
        typeof item["size"] !== "number" ||
        !Number.isSafeInteger(item["size"]) ||
        item["size"] < 0 ||
        safePath(item["path"]) === "asset.json" ||
        manifestFiles.has(item["path"])
      )
        throw new BusinessError("INVALID_ARGUMENT");
      manifestFiles.set(item["path"], item["size"]);
    }
    const files = [...manifestFiles].map(([path, size]) => ({
      path,
      kind: "file",
      size,
    }));
    const { title } = entry;
    let value: unknown;
    if (kind === "role") {
      const { description, promptPath, skills } = entry;
      if (
        typeof promptPath !== "string" ||
        !manifestFiles.has(promptPath) ||
        !Array.isArray(skills) ||
        new Set(skills.map((skill: unknown) => record(skill) && skill["id"]))
          .size !== skills.length ||
        skills.some(
          (skill) =>
            !record(skill) ||
            typeof skill["path"] !== "string" ||
            !manifestFiles.has(skill["path"]),
        )
      )
        throw new BusinessError("INVALID_ARGUMENT");
      value = { id, title, description, promptPath, skills, files };
    } else if (kind === "checker") {
      const { entry: main, parameters } = entry;
      if (
        typeof main !== "string" ||
        !manifestFiles.has(main) ||
        !Array.isArray(parameters) ||
        new Set(
          parameters.map(
            (parameter: unknown) => record(parameter) && parameter["id"],
          ),
        ).size !== parameters.length
      )
        throw new BusinessError("INVALID_ARGUMENT");
      value = { id, title, entry: main, parameters, files };
    } else {
      const { stages } = entry;
      if (!Array.isArray(stages)) throw new BusinessError("INVALID_ARGUMENT");
      value = {
        id,
        title,
        files,
        stages: await Promise.all(
          stages.map(async (stage: unknown) => {
            if (
              !record(stage) ||
              !record(stage["contract"]) ||
              !Array.isArray(stage["contract"]["attachments"]) ||
              !Array.isArray(stage["gates"])
            )
              throw new BusinessError("INVALID_ARGUMENT");
            const { stageId, proposer, contract, gates } = stage;
            const attachments = await Promise.all(
              (contract["attachments"] as unknown[]).map(async (attachment) => {
                if (
                  typeof attachment !== "string" ||
                  !manifestFiles.has(attachment)
                )
                  throw new BusinessError("INVALID_ARGUMENT");
                const node = await this.content.stat(
                  `${path}/${safePath(attachment)}`,
                );
                if (node?.kind !== "file")
                  throw new BusinessError("INVALID_ARGUMENT");
                return { kind: "cid", cid: node.cid };
              }),
            );
            const specs = await Promise.all(
              (gates as unknown[]).map(async (gate) => {
                if (!record(gate) || gate["kind"] !== "check") return gate;
                const checker = gate["checker"];
                if (typeof checker !== "string")
                  throw new BusinessError("INVALID_ARGUMENT");
                const checkerPath = `${path}/.checkers/${safeId(checker)}`;
                const frozen = await this.content.stat(checkerPath);
                if (!frozen) throw new BusinessError("INVALID_ARGUMENT");
                await this.#validateParameters(
                  checker,
                  checkerPath,
                  gate["params"],
                );
                return {
                  kind: "check",
                  checkerRef: this.#ref("checker", checker, frozen.cid),
                  params: gate["params"],
                };
              }),
            );
            return {
              stageId,
              proposer,
              contract: { text: contract["text"], attachments },
              gates: specs,
            };
          }),
        ),
      };
    }
    const validated = actions[`${kind}.get`].success.safeParse({
      ...this.version(),
      value,
    });
    if (!validated.success) throw new BusinessError("INVALID_ARGUMENT");
    return validated.data.value;
  }

  async info(kind: Asset, value: string) {
    const { id, path } = await this.asset(kind, value);
    return this.#info(kind, id, path);
  }

  async #validateParameters(id: string, path: string, params: unknown) {
    const checker = await this.#info("checker", id, path);
    if (!("parameters" in checker) || !record(params))
      throw new BusinessError("INVALID_ARGUMENT");
    const types = new Map(checker.parameters.map(({ id, type }) => [id, type]));
    for (const [key, value] of Object.entries(params))
      if (types.get(key) !== typeof value)
        throw new BusinessError("INVALID_ARGUMENT");
  }

  async frozenChecker(value: string, fromTemplate: boolean, params: unknown) {
    const { id, cid } = parseRef("checker", this.scope, value);
    const frozen = `/frozen/checkers/${safeId(id)}/${safeId(cid)}`;
    if (fromTemplate) {
      if ((await this.content.stat(frozen))?.cid !== cid)
        throw new BusinessError("UNAVAILABLE");
      await this.#validateParameters(id, frozen, params);
    } else {
      const current = await this.asset("checker", value);
      await this.#validateParameters(id, current.path, params);
      await this.content.preserve(frozen, cid);
    }
    return { id, cid, path: frozen };
  }

  async #register(kind: Asset, id: string, expectedRef: string | null) {
    safeId(id);
    const path = `/${kind}s/${id}`;
    this.#touch(path);
    const prior = await this.content.stat(path);
    if ((prior ? this.#ref(kind, id, prior.cid) : null) !== expectedRef)
      throw new BusinessError("STALE");
    const source = this.source();
    const provisional = `/frozen/imports/${safeId(source)}`;
    // The source is not readable from an unbound draft; mount it only in the candidate.
    await this.content.preserve(provisional, source);
    const node = await this.content.stat(provisional);
    if (node?.kind !== "directory" && node?.kind !== "bundle")
      throw new BusinessError("INVALID_ARGUMENT");
    const entry = await this.content.json(`${provisional}/asset.json`);
    if (!record(entry) || !Array.isArray(entry["files"]))
      throw new BusinessError("INVALID_ARGUMENT");
    const files = await this.content.walk(provisional);
    const declared = new Map<string, unknown>();
    for (const value of entry["files"] as unknown[]) {
      if (
        !record(value) ||
        typeof value["path"] !== "string" ||
        declared.has(value["path"])
      )
        throw new BusinessError("INVALID_ARGUMENT");
      declared.set(safePath(value["path"]), value["size"]);
    }
    for (const file of files) {
      if (file.path === "asset.json" || file.kind === "directory") continue;
      if (file.kind !== "file" || !declared.has(file.path))
        throw new BusinessError("INVALID_ARGUMENT");
      const stream = await this.content.root.downloadFile({
        target: { root: this.content.cid, path: `${provisional}/${file.path}` },
      });
      stream.stream.destroy();
      if (stream.contentLength !== declared.get(file.path))
        throw new BusinessError("INVALID_ARGUMENT");
      declared.delete(file.path);
    }
    if (declared.size) throw new BusinessError("INVALID_ARGUMENT");
    if (kind === "template") {
      if (!Array.isArray(entry["stages"]))
        throw new BusinessError("INVALID_ARGUMENT");
      const ids = new Set<string>();
      for (const raw of entry["stages"] as unknown[]) {
        if (
          !record(raw) ||
          !Array.isArray(raw["gates"]) ||
          typeof raw["proposer"] !== "string" ||
          !(await this.content.stat(`/roles/${safeId(raw["proposer"])}`))
        )
          throw new BusinessError("INVALID_ARGUMENT");
        for (const gate of raw["gates"] as unknown[]) {
          if (
            record(gate) &&
            gate["kind"] === "review" &&
            gate["reviewer"] !== "user" &&
            (typeof gate["reviewer"] !== "string" ||
              !(await this.content.stat(`/roles/${safeId(gate["reviewer"])}`)))
          )
            throw new BusinessError("INVALID_ARGUMENT");
          if (!record(gate) || gate["kind"] !== "check") continue;
          if (typeof gate["checker"] !== "string")
            throw new BusinessError("INVALID_ARGUMENT");
          ids.add(safeId(gate["checker"]));
        }
      }
      for (const checker of ids) {
        const found = await this.content.stat(`/checkers/${checker}`);
        if (!found) throw new BusinessError("NOT_FOUND");
        await this.content.preserve(
          `/frozen/checkers/${checker}/${safeId(found.cid)}`,
          found.cid,
        );
        await this.content.preserve(
          `${provisional}/.checkers/${checker}`,
          found.cid,
        );
      }
    }
    await this.#info(kind, id, provisional);
    const candidate = await this.content.stat(provisional);
    if (!candidate) throw new BusinessError("UNAVAILABLE");
    await this.content.write([
      bind(path, candidate.cid, prior?.cid),
      remove(provisional, candidate.cid),
    ]);
    return this.#ref(kind, id, candidate.cid);
  }

  async #run(request: Request): Promise<unknown> {
    const tagById = async (id: string) => {
      const tag = (await this.tags()).find(
        ({ definition }) => definition.id === id,
      );
      if (!tag) throw new BusinessError("NOT_FOUND");
      return tag;
    };
    switch (request.method) {
      case "role.list":
      case "checker.list":
      case "template.list": {
        const kind =
          request.method === "role.list"
            ? "role"
            : request.method === "checker.list"
              ? "checker"
              : "template";
        const dir = `/${kind}s`;
        const items = [];
        if (await this.content.stat(dir))
          for (const entry of await this.content.list(dir)) {
            const id = entry.name;
            if (
              !this.visible({ kind, id }) ||
              !(await this.matches(
                { kind, id },
                request.params.filter.map(({ value }) => value),
              ))
            )
              continue;
            const { title } = await this.#info(
              kind,
              id,
              `${dir}/${safeId(id)}`,
            );
            items.push({ id, title, ref: this.#ref(kind, id, entry.cid) });
          }
        return this.page(items, request.params.page, request);
      }
      case "role.get":
      case "checker.get":
      case "template.get":
        return this.info(
          request.method === "role.get"
            ? "role"
            : request.method === "checker.get"
              ? "checker"
              : "template",
          request.params.ref,
        );
      case "role.put":
      case "checker.put":
      case "template.put":
        return this.#register(
          request.method === "role.put"
            ? "role"
            : request.method === "checker.put"
              ? "checker"
              : "template",
          request.params.id,
          request.params.expectedRef,
        );
      case "role.remove":
      case "checker.remove":
      case "template.remove": {
        const kind =
          request.method === "role.remove"
            ? "role"
            : request.method === "checker.remove"
              ? "checker"
              : "template";
        const { id, expectedRef } = request.params;
        const path = targetPath({ kind, id });
        this.#touch(path);
        const prior = await this.content.stat(path);
        if (!prior || this.#ref(kind, id, prior.cid) !== expectedRef)
          throw new BusinessError("STALE");
        const changes = await this.#migrate((target) =>
          equalTarget(target, { kind, id }),
        );
        await this.#change([remove(path, prior.cid), ...changes]);
        return null;
      }
      case "wiki.list": {
        const { path, recursive, filter, page } = request.params;
        const directory = path ? `/wiki/${safePath(path)}` : "/wiki";
        const node = await this.content.stat(directory);
        if ((!node && path) || (node && node.kind !== "directory"))
          throw new BusinessError("NOT_FOUND");
        const items = [];
        if (node)
          for (const entry of await this.content.walk(
            directory,
            this.content.cid,
            recursive,
          )) {
            const key = path ? `${path}/${entry.path}` : entry.path;
            if (!this.visible({ kind: "wiki", path: key })) continue;
            if (
              filter.length &&
              (entry.kind === "directory" ||
                !(await this.matches(
                  { kind: "wiki", path: key },
                  filter.map(({ value }) => value),
                )))
            )
              continue;
            items.push({
              path: key,
              kind: entry.kind === "directory" ? "directory" : "document",
              ref: this.#ref("wiki", key, entry.cid),
            });
          }
        return this.page(
          items.sort((a, b) => compare(a.path, b.path)),
          page,
          request,
        );
      }
      case "wiki.put": {
        const { path, expectedRef } = request.params;
        const full = targetPath({ kind: "wiki", path });
        this.#touch(full);
        await this.#wikiParent(path);
        const prior = await this.content.stat(full);
        if ((prior ? this.#ref("wiki", path, prior.cid) : null) !== expectedRef)
          throw new BusinessError("STALE");
        if (prior && prior.kind !== "file")
          throw new BusinessError("INVALID_ARGUMENT");
        const cid = this.source();
        const probe = await this.content.stat("/", cid);
        if (probe?.kind !== "file") throw new BusinessError("INVALID_ARGUMENT");
        if (cid !== prior?.cid)
          await this.content.write([bind(full, cid, prior?.cid)]);
        return this.#ref("wiki", path, cid);
      }
      case "wiki.remove":
      case "wiki.move": {
        const from =
          request.method === "wiki.move"
            ? request.params.fromPath
            : request.params.path;
        const to =
          request.method === "wiki.move" ? request.params.toPath : null;
        const path = targetPath({ kind: "wiki", path: from });
        const destination =
          to === null ? null : targetPath({ kind: "wiki", path: to });
        this.#touch(...(destination ? [path, destination] : [path]));
        const prior = await this.content.stat(path);
        if (
          !prior ||
          this.#ref("wiki", from, prior.cid) !== request.params.expectedRef
        )
          throw new BusinessError("STALE");
        if (to !== null && destination) {
          await this.#wikiParent(to);
          if (await this.content.stat(destination))
            throw new BusinessError("STALE");
        }
        const migrated = await this.#migrate(
          (target) => target.kind === "wiki" && subtree(target.path, from),
          to === null
            ? undefined
            : (target) => ({
                kind: "wiki",
                path: `${to}${targetKey(target).slice(from.length)}`,
              }),
        );
        await this.#change([
          ...(destination ? [bind(destination, prior.cid)] : []),
          remove(path, prior.cid),
          ...migrated,
        ]);
        return to === null ? null : this.#ref("wiki", to, prior.cid);
      }
      case "tag.create": {
        const { tagId, type, description, options } = request.params;
        if (
          (await this.tags()).some(({ definition }) => definition.id === tagId)
        )
          throw new BusinessError("STALE");
        await this.#change([
          await this.#save({
            definition: { id: tagId, type, description, options },
            bindings: [],
          }),
        ]);
        return { tagId };
      }
      case "tag.remove": {
        const { cid } = await tagById(request.params.tagId);
        await this.#change([
          remove(`/tags/${safeId(request.params.tagId)}.json`, cid),
        ]);
        return null;
      }
      case "tag.update": {
        const { definition, bindings, cid } = await tagById(
          request.params.tagId,
        );
        const next = { ...definition };
        for (const change of request.params.changes) {
          if (change.field === "description") next.description = change.value;
          else if (next.type === "enum") next.options = change.value;
          else throw new BusinessError("INVALID_ARGUMENT");
        }
        if (bindings.some(({ value }) => !checkTagValue(next, value).ok))
          throw new BusinessError("INVALID_ARGUMENT");
        if (canonical(definition) !== canonical(next))
          await this.#change([
            await this.#save({ definition: next, bindings }, cid),
          ]);
        return null;
      }
      case "tag.set":
      case "tag.unset": {
        const { target, tagId } = request.params;
        const { definition, bindings, cid } = await tagById(tagId);
        if (!this.visible(target)) throw new BusinessError("FORBIDDEN");
        if (target.kind === "task") {
          if (
            !(await this.taskExists(
              target.id,
              this.call.grant.actor === "Worker",
            ))
          )
            throw new BusinessError(
              this.call.grant.actor === "Worker" ? "FORBIDDEN" : "NOT_FOUND",
            );
        } else {
          const found = await this.content.stat(targetPath(target));
          if (!found || (target.kind === "wiki" && found.kind !== "file"))
            throw new BusinessError("NOT_FOUND");
        }
        const old = bindings.find((item) => equalTarget(item.target, target));
        const next = bindings.filter(
          (item) => !equalTarget(item.target, target),
        );
        if (request.method === "tag.set") {
          const { value } = request.params;
          if (!checkTagValue(definition, value).ok)
            throw new BusinessError("INVALID_ARGUMENT");
          if (old?.value === value) return null;
          next.push({ target, value });
        } else if (!old) return null;
        await this.#change([
          await this.#save({ definition, bindings: next }, cid),
        ]);
        return null;
      }
      case "tag.get": {
        const { definition, bindings } = await tagById(request.params.tagId);
        const { filter, page } = request.params;
        const items = bindings
          .filter(
            ({ target, value }) =>
              this.visible(target) &&
              filter.every((item) =>
                item.field === "kind"
                  ? item.value === target.kind
                  : item.value === value,
              ),
          )
          .sort(
            (a, b) =>
              compare(a.target.kind, b.target.kind) ||
              compare(targetKey(a.target), targetKey(b.target)),
          );
        return { definition, bindings: this.page(items, page, request) };
      }
      case "tag.list": {
        const { query, page } = request.params;
        const tags = await this.tags();
        if (query.kind === "definitions")
          return this.page(
            tags.map((tag) => tag.definition),
            page,
            request,
          );
        if (!this.visible(query.target)) throw new BusinessError("FORBIDDEN");
        return this.page(
          tags.flatMap(({ definition, bindings }) =>
            bindings
              .filter(({ target }) => equalTarget(target, query.target))
              .map(({ value }) => ({ definition, value })),
          ),
          page,
          request,
        );
      }
      default:
        throw new BusinessError("UNAVAILABLE");
    }
  }

  async execute() {
    const { request } = this.call;
    if (request.method !== "batch") {
      const value = await this.#run(request);
      return value === null ? this.version() : { ...this.version(), value };
    }
    const results = [];
    for (const [index, item] of children(request).entries()) {
      try {
        const result = await this.#run(item);
        if (
          request.params.mode.kind === "write" &&
          record(result) &&
          (typeof result["next"] === "string" ||
            (record(result["bindings"]) &&
              typeof result["bindings"]["next"] === "string"))
        )
          throw new BusinessError("INVALID_ARGUMENT");
        results.push(result);
      } catch (error) {
        if (error instanceof BusinessError)
          throw new BusinessError(error.code, index);
        throw error;
      }
    }
    return { ...this.version(), results };
  }
}
