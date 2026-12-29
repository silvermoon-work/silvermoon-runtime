import type { IncomingMessage } from "node:http";

const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export class InputLimit extends Error {}

export async function readBody(req: IncomingMessage): Promise<Buffer> {
  const parts: Buffer[] = [];
  let size = 0;
  for await (const value of req.iterator({ destroyOnReturn: false })) {
    const bytes = Buffer.isBuffer(value) ? value : Buffer.from(String(value));
    size += bytes.length;
    if (size > 1024 * 1024) throw new InputLimit();
    parts.push(bytes);
  }
  return Buffer.concat(parts, size);
}

export function parseJson(body: Uint8Array): unknown {
  const input = utf8.decode(body);
  const token =
    /[ \t\r\n]*(?:(?<string>"(?:[^"\\\u0000-\u001f]|\\(?:["\\/bfnrt]|u[\da-fA-F]{4}))*")|(?<number>-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?)|(?<other>true|false|null|[\[\]{},:]))/y;
  const invalid = () => new SyntaxError("INVALID_JSON");
  let end = 0;
  function scan() {
    end = token.lastIndex;
    return token.exec(input);
  }
  let current = scan();
  function pop() {
    const result = current;
    if (!result?.groups) throw invalid();
    current = scan();
    return result.groups;
  }
  const at = (value: string) => current?.groups?.["other"] === value;
  function string(value: string) {
    const data: string = JSON.parse(value);
    if (Buffer.byteLength(data) > 256 * 1024) throw new InputLimit();
    return data;
  }
  function parse(depth: number): unknown {
    if (depth > 32) throw new InputLimit();
    const next = pop();
    if (next["string"] !== undefined) return string(next["string"]);
    if (next["number"] !== undefined) {
      const number = Number(next["number"]);
      if (
        !Number.isFinite(number) ||
        Math.abs(number) > Number.MAX_SAFE_INTEGER
      )
        throw invalid();
      return number;
    }
    switch (next["other"]) {
      case "true":
        return true;
      case "false":
        return false;
      case "null":
        return null;
      case "{": {
        const fields = new Map<string, unknown>();
        if (!at("}")) {
          do {
            const key = pop()["string"];
            if (!key || !at(":")) throw invalid();
            const name = string(key);
            if (fields.has(name)) throw invalid();
            pop();
            fields.set(name, parse(depth + 1));
            if (!at(",")) break;
            pop();
          } while (true);
        }
        if (!at("}")) throw invalid();
        pop();
        return Object.fromEntries(fields);
      }
      case "[": {
        const entries: unknown[] = [];
        if (!at("]")) {
          do {
            entries.push(parse(depth + 1));
            if (!at(",")) break;
            pop();
          } while (true);
        }
        if (!at("]")) throw invalid();
        pop();
        return entries;
      }
      default:
        throw invalid();
    }
  }
  const result = parse(1);
  if (current || /[^ \t\r\n]/.test(input.slice(end))) throw invalid();
  return result;
}
