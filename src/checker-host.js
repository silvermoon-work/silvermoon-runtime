import { decode, record, strictJson } from "./internal.ts";

const codes = { ISOLATION: 21, CHECK_TRAP: 22, CHECK_OUTPUT: 23, LIMIT: 24 };

function memoryAllowed(bytes) {
  let offset = 8;
  const uint = () => {
    let value = 0;
    for (let shift = 0; shift <= 28; shift += 7) {
      if (offset >= bytes.length) throw new RangeError();
      const byte = bytes[offset++];
      value += (byte & 127) * 2 ** shift;
      if (byte < 128) {
        if (value > 0xffffffff) throw new RangeError();
        return value;
      }
    }
    throw new RangeError();
  };
  while (offset < bytes.length) {
    const section = bytes[offset++];
    const size = uint();
    const end = offset + size;
    if (end > bytes.length) return false;
    if (section === 5) {
      if (uint() !== 1 || uint() !== 1) return false;
      const min = uint(),
        max = uint();
      return offset === end && min <= max && max <= 256;
    }
    offset = end;
  }
  return false;
}

async function main() {
  const chunks = [];
  let count = 0;
  for await (const chunk of process.stdin) {
    count += chunk.length;
    if (count > 6 * 1024 * 1024) return codes.LIMIT;
    chunks.push(chunk);
  }
  let request;
  try {
    request = strictJson(Buffer.concat(chunks), "CHECK_OUTPUT");
  } catch {
    return codes.CHECK_OUTPUT;
  }
  if (
    !record(request) ||
    typeof request.module !== "string" ||
    typeof request.input !== "string"
  )
    return codes.CHECK_OUTPUT;
  const binary = Buffer.from(request.module, "base64");
  const input = Buffer.from(request.input);
  if (binary.length > 1024 * 1024 || input.length > 4 * 1024 * 1024)
    return codes.LIMIT;
  let module;
  try {
    module = new WebAssembly.Module(new Uint8Array(binary));
  } catch {
    return codes.CHECK_TRAP;
  }
  try {
    if (WebAssembly.Module.imports(module).length || !memoryAllowed(binary))
      return codes.ISOLATION;
  } catch {
    return codes.ISOLATION;
  }
  try {
    const { memory, alloc, check } = new WebAssembly.Instance(module).exports;
    if (
      !(memory instanceof WebAssembly.Memory) ||
      typeof alloc !== "function" ||
      typeof check !== "function"
    )
      return codes.ISOLATION;
    const ptr = alloc(input.length);
    if (
      !Number.isInteger(ptr) ||
      ptr < 0 ||
      ptr + input.length > memory.buffer.byteLength
    )
      return codes.CHECK_OUTPUT;
    new Uint8Array(memory.buffer, ptr, input.length).set(input);
    const result = check(ptr, input.length);
    if (typeof result !== "bigint") return codes.CHECK_OUTPUT;
    const raw = BigInt.asUintN(64, result);
    const start = Number(raw >> 32n),
      size = Number(raw & 0xffffffffn);
    if (size > 64 * 1024) return codes.LIMIT;
    if (!size || start + size > memory.buffer.byteLength)
      return codes.CHECK_OUTPUT;
    const bytes = Buffer.from(new Uint8Array(memory.buffer, start, size));
    try {
      decode(bytes);
    } catch {
      return codes.CHECK_OUTPUT;
    }
    process.stdout.write(bytes);
    return 0;
  } catch {
    return codes.CHECK_TRAP;
  }
}

process.exitCode = await main();
