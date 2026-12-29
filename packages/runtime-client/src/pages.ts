import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import type { Method, Params, Result } from "@silvermoon-ai/runtime-protocol";
import type { RuntimeClient } from "./client.js";
import { ClientError, positive } from "./errors.js";

export type PageMethod = {
  [M in Method]: "page" extends keyof Params<M> ? M : never;
}[Method];
export type PageQuery<M extends PageMethod> = Omit<Params<M>, "page">;
export type PageOptions = {
  limit: number;
  maxPages?: number;
  signal?: AbortSignal | undefined;
};
type Slice<T = unknown> = { items: T[]; next: string | null };
type Entries<R> =
  R extends Slice<infer T>
    ? T
    : R extends { value: infer V }
      ? V extends { bindings: Slice<infer T> }
        ? T
        : Entries<V>
      : never;
type Page<M extends PageMethod> = {
  response: Result<M>;
  items: Entries<Result<M>>[];
  next: string | null;
};
type Selectors = {
  [M in PageMethod]: (result: Result<M>) => Slice<Entries<Result<M>>>;
};

const selectors: Selectors = {
  "adapter.list": (r: Result<"adapter.list">) => r,
  "artifact.diff": (r: Result<"artifact.diff">) => r.value,
  "artifact.list": (r: Result<"artifact.list">) => r.value,
  "bulletin.list": (r: Result<"bulletin.list">) => r.value,
  "checker.list": (r: Result<"checker.list">) => r.value,
  "execution.list": (r: Result<"execution.list">) => r,
  "role.list": (r: Result<"role.list">) => r.value,
  "runtime.attention": (r: Result<"runtime.attention">) => r,
  "squad.list": (r: Result<"squad.list">) => r,
  "tag.get": (r: Result<"tag.get">) => r.value.bindings,
  "tag.list": (r: Result<"tag.list">) => r.value,
  "task.directive.list": (r: Result<"task.directive.list">) => r.value,
  "task.list": (r: Result<"task.list">) => r.value,
  "task.stage.submission.list": (r: Result<"task.stage.submission.list">) =>
    r.value,
  "template.list": (r: Result<"template.list">) => r.value,
  "wiki.list": (r: Result<"wiki.list">) => r.value,
};

export function pages<M extends PageMethod>(
  client: RuntimeClient,
  method: M,
  query: PageQuery<M>,
  { limit, maxPages = 1000, signal }: PageOptions,
): AsyncIterable<Page<M>> {
  positive(limit, "limit");
  positive(maxPages, "maxPages");
  if (
    typeof query !== "object" ||
    query === null ||
    Array.isArray(query) ||
    Object.hasOwn(query, "page")
  ) {
    throw new ClientError("input", "Expected an unpaged query");
  }
  const params: unknown = Object.create(Object.getPrototypeOf(query), {
    ...Object.getOwnPropertyDescriptors(query),
    page: { value: { limit, cursor: null }, enumerable: true },
  });
  const validated = checkRequest({
    jsonrpc: "2.0",
    id: "00000000-0000-7000-8000-000000000000",
    method,
    params,
  });
  if (!validated.ok)
    throw new ClientError("input", "Invalid page query", {
      issue: validated.issue,
    });
  const base = validated.value.params;
  return (async function* () {
    const seen = new Set<string>();
    let cursor: string | null = null;
    for (let count = 0; count < maxPages; count++) {
      // The registry checked method and params together; only the validated cursor changes.
      const args = [
        method,
        { ...base, page: { limit, cursor } },
        signal ? { signal } : {},
      ] as Parameters<RuntimeClient["call"]>;
      const response = (await client.call(...args)) as Result<M>;
      const select = selectors[method];
      const { items, next } = select(response);
      if (next !== null && seen.has(next))
        throw new ClientError("protocol", "Pagination cursor repeated");
      yield { response, items, next };
      if (next === null) return;
      seen.add(next);
      cursor = next;
    }
    throw new ClientError("limit", "Pagination page budget exceeded");
  })();
}

export async function collect<M extends PageMethod>(
  client: RuntimeClient,
  method: M,
  query: PageQuery<M>,
  options: PageOptions & { maxItems?: number },
) {
  const cap =
    options.maxItems === undefined
      ? Infinity
      : positive(options.maxItems, "maxItems");
  const items: Entries<Result<M>>[] = [];
  for await (const page of pages(client, method, query, options)) {
    const remaining = cap - items.length;
    for (const item of page.items.slice(0, remaining)) items.push(item);
    if (items.length === cap)
      return {
        items,
        truncated: page.items.length > remaining || page.next !== null,
      };
  }
  return { items, truncated: false };
}
