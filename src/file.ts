import { streamToAsyncIterable } from './conversions';

const MIN_PREALLOCATE_BYTES = 128 * 1024 * 1024;

async function streamToBuffer(
  stream: ReadableStream<Uint8Array>,
  sizeHint: number
): Promise<Uint8Array<ArrayBuffer>> {
  const capacity =
    sizeHint >= MIN_PREALLOCATE_BYTES && Number.isSafeInteger(sizeHint)
      ? sizeHint
      : 0;
  let prefix: Uint8Array<ArrayBuffer> | undefined;
  const chunks: Uint8Array[] = [];
  let byteLength = 0;
  // Don't let a short body force an allocation disproportionate to bytes received.
  const preallocateAt = Math.ceil(capacity / 2);
  for await (const chunk of streamToAsyncIterable(stream)) {
    if (!chunk.byteLength) continue;
    const nextLength = byteLength + chunk.byteLength;
    if (
      byteLength < preallocateAt &&
      nextLength >= preallocateAt &&
      nextLength < capacity
    ) {
      try {
        prefix = new Uint8Array(capacity);
      } catch (error) {
        if (!(error instanceof RangeError)) throw error;
      }
      if (prefix) {
        let offset = 0;
        for (const buffered of chunks) {
          prefix.set(buffered, offset);
          offset += buffered.byteLength;
        }
        chunks.length = 0;
      }
    }
    if (prefix && nextLength <= prefix.byteLength) {
      prefix.set(chunk, byteLength);
    } else {
      if (prefix) {
        chunks.push(prefix.subarray(0, byteLength));
        prefix = undefined;
      }
      chunks.push(chunk);
    }
    byteLength = nextLength;
  }

  if (prefix) {
    return byteLength === prefix.byteLength
      ? prefix
      : prefix.slice(0, byteLength);
  }

  const buffer = new Uint8Array(byteLength);
  let offset = 0;
  for (const chunk of chunks) {
    buffer.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return buffer;
}

async function streamToText(
  stream: ReadableStream<Uint8Array>
): Promise<string> {
  const decoder = new TextDecoder();
  let output = '';
  for await (const chunk of streamToAsyncIterable(stream))
    output += decoder.decode(chunk, { stream: true });
  return output + decoder.decode();
}

export interface StreamFileOptions {
  type?: string;
  lastModified?: number;
  size?: number;
}

// NOTE: Instantiating a `File` isn't free, but we can skip it entirely since we implement
// the entire interface of `File` with a manual prototype class
function _File() {}
_File.prototype = Object.create(File.prototype);
const fileClass = (): typeof File => _File as any;

export class StreamFile extends fileClass() implements File {
  #stream: ReadableStream<Uint8Array<ArrayBuffer>>;
  #lastModified: number;
  #size: number;
  #type: string;
  #name: string;

  constructor(
    stream: ReadableStream<Uint8Array<ArrayBuffer>> | BlobPart[],
    name: string,
    options: StreamFileOptions
  ) {
    super([], name, options);
    this.#stream = Array.isArray(stream) ? new Blob(stream).stream() : stream;
    this.#type = options.type ?? 'application/octet-stream';
    this.#lastModified = options.lastModified || 0;
    this.#size = options.size || 0;
    this.#name = name;
  }

  get lastModified() {
    return this.#lastModified;
  }

  get size() {
    return this.#size;
  }

  get name() {
    return this.#name;
  }

  set name(name: string) {
    this.#name = name;
  }

  get type() {
    return this.#type;
  }

  set type(type: string) {
    this.#type = type;
  }

  stream() {
    return this.#stream;
  }

  async bytes() {
    return await streamToBuffer(this.#stream, this.#size);
  }

  async arrayBuffer() {
    return (await this.bytes()).buffer;
  }

  async text() {
    return await streamToText(this.#stream);
  }

  async json() {
    return JSON.parse(await this.text());
  }

  slice(): never {
    throw new TypeError(
      "StreamFiles are streams and don't support conversion to Blobs"
    );
  }
}
