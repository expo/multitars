import { describe, it, expect } from 'vitest';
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

  it('returns only the bytes read when an eligible hint overestimates the size', async () => {
    const file = new StreamFile(['abc'], '', { size: 128 * 1024 * 1024 });
    const buffer = await file.arrayBuffer();
    expect(buffer.byteLength).toBe(3);
    expect(new TextDecoder().decode(buffer)).toBe('abc');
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
