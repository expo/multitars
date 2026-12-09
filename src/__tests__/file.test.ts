import { describe, it, expect, vi } from 'vitest';
import { StreamFile } from '../file';

describe('StreamFile', () => {
  it.each([undefined, 0, 1, 3, 5, 10, 5.5, Number.MAX_SAFE_INTEGER])(
    'returns all bytes in an exact-sized ArrayBuffer with size hint %s',
    async size => {
      const stream = new ReadableStream<Uint8Array<ArrayBuffer>>({
        start(controller) {
          controller.enqueue(new Uint8Array(0));
          controller.enqueue(new Uint8Array([1, 2]));
          controller.enqueue(new Uint8Array([3, 4, 5]));
          controller.close();
        },
      });
      const buffer = await new StreamFile(stream, '', { size }).arrayBuffer();
      expect(new Uint8Array(buffer)).toEqual(new Uint8Array([1, 2, 3, 4, 5]));
    }
  );

  it('returns an empty buffer for an empty stream with a nonzero size hint', async () => {
    const file = new StreamFile([], '', { size: 5 });
    expect(await file.bytes()).toEqual(new Uint8Array(0));
  });

  it('does not allocate from a large hint when only a small body arrives', async () => {
    const size = 1024 * 1024 * 1024;
    const file = new StreamFile(['abc'], '', { size });
    const allocate = vi.fn();
    const original = Uint8Array;
    vi.stubGlobal(
      'Uint8Array',
      new Proxy(original, {
        construct(target, args) {
          allocate(...args);
          return Reflect.construct(target, args);
        },
      })
    );
    try {
      const buffer = await file.arrayBuffer();
      expect(buffer.byteLength).toBe(3);
      expect(new TextDecoder().decode(buffer)).toBe('abc');
      expect(allocate).not.toHaveBeenCalledWith(size);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('decodes independent text streams concurrently', async () => {
    const file = () =>
      new StreamFile(
        new ReadableStream({
          start(controller) {
            controller.enqueue(new Uint8Array([0xe7]));
            controller.enqueue(new Uint8Array([0x95, 0x8c]));
            controller.close();
          },
        }),
        '',
        {}
      );
    expect(await Promise.all([file().text(), file().text()])).toEqual([
      '界',
      '界',
    ]);
  });

  it('strips an initial BOM from body text like Blob.text', async () => {
    const text = '\uFEFFcontent';
    expect(await new StreamFile([text], '', {}).text()).toBe(
      await new Blob([text]).text()
    );
  });

  it('extends File', async () => {
    const file = new StreamFile([], '', {});
    expect(file).toBeInstanceOf(File);
  });
});
