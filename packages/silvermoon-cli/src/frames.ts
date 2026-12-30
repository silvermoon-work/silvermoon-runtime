import type { Duplex } from "node:stream";
import { close, read, write } from "node:fs";
import { promisify } from "node:util";
import { HostError, MiB, strictJson, utf8 } from "./inputs.js";

type Pipe = {
  read(): Promise<Buffer | null>;
  write(body: Buffer): Promise<void>;
};

function frameIo(pipe: Pipe) {
  let buffer: Buffer = Buffer.alloc(0);
  async function take(length: number, allowEof = false) {
    const bytes = Buffer.alloc(length);
    for (let offset = 0; offset < length;) {
      if (!buffer.length) {
        const next = await pipe.read();
        if (next === null) {
          if (!offset && allowEof) return null;
          throw new HostError("SOURCE_FRAME_INVALID");
        }
        buffer = next;
      }
      const read = buffer.copy(bytes, offset);
      buffer = buffer.subarray(read);
      offset += read;
    }
    return bytes;
  }
  return {
    async read() {
      const header = await take(4, true);
      if (!header) return null;
      const length = header.readUInt32BE();
      if (length === 0 || length > MiB)
        throw new HostError("SOURCE_FRAME_INVALID");
      return strictJson(utf8((await take(length))!));
    },
    async write(data: unknown) {
      const body = Buffer.from(JSON.stringify(data));
      if (body.length > MiB) throw new HostError("SOURCE_FRAME_INVALID");
      const header = Buffer.alloc(4);
      header.writeUInt32BE(body.length);
      await pipe.write(Buffer.concat([header, body]));
    },
  };
}

export function frames(stream: Duplex) {
  const reader = (stream as AsyncIterable<Buffer>)[Symbol.asyncIterator]();
  return frameIo({
    async read() {
      const step = await reader.next();
      return step.done ? null : step.value;
    },
    write(body) {
      return new Promise<void>((resolve, reject) => {
        stream.write(body, (error) => {
          if (error) reject(error);
          else resolve();
        });
      });
    },
  });
}

export function inheritedFrames(fd: number) {
  const fdRead = promisify(read);
  const fdWrite = promisify(write);
  let closed = false;
  // On Windows a child stdio pipe is an inherited CRT handle, not a libuv Socket.
  const wire = frameIo({
    async read() {
      if (closed) return null;
      const bytes = Buffer.alloc(65_536);
      const { bytesRead } = await fdRead(fd, bytes, 0, bytes.length, null);
      return bytesRead ? bytes.subarray(0, bytesRead) : null;
    },
    async write(bytes) {
      for (let offset = 0; offset < bytes.length;) {
        if (closed) throw new HostError("SOURCE_UNAVAILABLE");
        const { bytesWritten } = await fdWrite(
          fd,
          bytes,
          offset,
          bytes.length - offset,
          null,
        );
        if (!bytesWritten) throw new HostError("SOURCE_UNAVAILABLE");
        offset += bytesWritten;
      }
    },
  });
  return {
    wire,
    close() {
      if (closed) return Promise.resolve();
      closed = true;
      return promisify(close)(fd);
    },
  };
}
