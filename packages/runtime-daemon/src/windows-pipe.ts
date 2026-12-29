import { spawn } from "node:child_process";
import { Socket } from "node:net";
import type { Server } from "node:http";
import { fileURLToPath } from "node:url";
import { abortable } from "./supervisor.js";

const chunkSize = 32_768;
export const windowsHelper = fileURLToPath(
  new URL("../dist/windows.exe", import.meta.url),
);

export async function bindWindowsPipe(server: Server, endpoint: string) {
  const native = spawn(windowsHelper, ["pipe", endpoint], {
    stdio: ["pipe", "pipe", "ignore"],
    windowsHide: true,
  });
  const ready = Promise.withResolvers<void>();
  const ended = Promise.withResolvers<number | null>();
  const sockets = new Map<number, PipeSocket>();
  let stopping = false;
  const fail = () => {
    ready.reject(new Error("IPC_NATIVE_FAILED"));
    for (const socket of sockets.values()) socket.destroy();
    if (!stopping) server.emit("error", new Error("IPC_NATIVE_FAILED"));
  };
  native.once("error", () => {
    ended.resolve(null);
    fail();
  });
  native.once("exit", (code) => {
    ended.resolve(code);
    if (!stopping) fail();
  });
  native.stdin.on("error", fail);
  type Callback = (error?: Error | null) => void;
  function write(type: number, id: number, data: Buffer = Buffer.alloc(0)) {
    if (native.stdin.destroyed) return;
    const header = Buffer.alloc(9);
    header.writeUInt8(type);
    header.writeInt32LE(id, 1);
    header.writeInt32LE(data.length, 5);
    native.stdin.write(Buffer.concat([header, data]));
  }
  class PipeSocket extends Socket {
    #credit = false;
    #remoteClosed = false;
    #output: { bytes: Buffer; offset: number; done: Callback } | undefined;
    constructor(readonly connection: number) {
      super();
    }
    override _read() {
      if (!this.#credit) {
        this.#credit = true;
        write(4, this.connection);
      }
    }
    receive(bytes: Buffer) {
      this.#credit = false;
      this.push(bytes);
    }
    remoteClose() {
      this.#remoteClosed = true;
      this.destroy();
    }
    override _write(
      bytes: Buffer | string,
      encoding: BufferEncoding,
      done: Callback,
    ) {
      this.#output = {
        bytes: Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes, encoding),
        offset: 0,
        done,
      };
      this.ack();
    }
    override _writev(
      entries: { chunk: Buffer | string; encoding: BufferEncoding }[],
      done: Callback,
    ) {
      this._write(
        Buffer.concat(
          entries.map(({ chunk, encoding }) =>
            Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding),
          ),
        ),
        "utf8",
        done,
      );
    }
    ack() {
      const current = this.#output;
      if (!current) return;
      if (current.offset === current.bytes.length) {
        this.#output = undefined;
        current.done();
      } else {
        const data = current.bytes.subarray(
          current.offset,
          current.offset + chunkSize,
        );
        current.offset += data.length;
        write(2, this.connection, data);
      }
    }
    override _final(done: Callback) {
      done();
      this.destroy();
    }
    override _destroy(error: Error | null, done: Callback) {
      sockets.delete(this.connection);
      if (!this.#remoteClosed) write(3, this.connection);
      this.#output?.done(new Error("IPC_CLOSED"));
      this.#output = undefined;
      done(error);
      // Socket normally emits the close notification in its native _destroy.
      queueMicrotask(() => this.emit("close", error !== null));
    }
  }

  let buffered: Buffer<ArrayBufferLike> = Buffer.alloc(0);
  native.stdout.on("data", (data: Buffer) => {
    buffered = Buffer.concat([buffered, data]);
    while (buffered.length >= 9) {
      const type = buffered.readUInt8();
      const id = buffered.readInt32LE(1);
      const size = buffered.readInt32LE(5);
      if (size < 0 || size > chunkSize) {
        native.kill();
        return;
      }
      if (buffered.length < 9 + size) return;
      const content = buffered.subarray(9, 9 + size);
      buffered = buffered.subarray(9 + size);
      if (type === 0 && id === 0 && !size) ready.resolve();
      else if (type === 1 && !size && !sockets.has(id)) {
        const socket = new PipeSocket(id);
        sockets.set(id, socket);
        server.emit("connection", socket);
        socket.read(0);
      } else if (type === 2 && size) sockets.get(id)?.receive(content);
      else if (type === 3 && !size) sockets.get(id)?.remoteClose();
      else if (type === 4 && !size) sockets.get(id)?.ack();
      else {
        native.kill();
        return;
      }
    }
  });
  const close = async () => {
    stopping = true;
    for (const socket of sockets.values()) socket.destroy();
    native.stdin.end();
    const code = await abortable(ended.promise, AbortSignal.timeout(5_000));
    if (code !== 0) throw new Error("IPC_NATIVE_STOP_FAILED");
  };
  try {
    await abortable(ready.promise, AbortSignal.timeout(5_000));
  } catch (error) {
    native.stdin.end();
    await abortable(ended.promise, AbortSignal.timeout(5_000));
    throw error;
  }
  return close;
}
