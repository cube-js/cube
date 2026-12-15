import { PassThrough, Readable, Writable } from 'stream';

import { pipeToWriter } from '../js/pipe-to-writer';

// Mirrors the writer in wrapNativeFunctionWithStream: a failure reaches the client from destroy()
const createWriter = () => {
  const rows: unknown[] = [];
  let finish: (outcome: { rows: unknown[], error: Error | null }) => void = () => undefined;
  const outcome = new Promise<{ rows: unknown[], error: Error | null }>((resolve) => { finish = resolve; });

  const writable = new Writable({
    objectMode: true,
    write(row, _encoding, callback) {
      rows.push(row);
      callback();
    },
    destroy(error, callback) {
      finish({ rows, error });
      callback(null);
    },
  });

  return { writable, outcome };
};

describe('pipeToWriter', () => {
  it('writes every row and ends the writer', async () => {
    const { writable, outcome } = createWriter();

    pipeToWriter(Readable.from([{ id: 1 }, { id: 2 }]), writable);

    await expect(outcome).resolves.toEqual({ rows: [{ id: 1 }, { id: 2 }], error: null });
  });

  it('fails the writer when the stream fails while it is read', async () => {
    const { writable, outcome } = createWriter();
    const stream = new PassThrough({ objectMode: true });

    pipeToWriter(stream, writable);
    stream.write({ id: 1 });
    stream.destroy(new Error('division by zero'));

    expect((await outcome).error).toEqual(new Error('division by zero'));
  });

  it('fails the writer when the stream failed before it was piped', async () => {
    const { writable, outcome } = createWriter();
    const stream = new PassThrough({ objectMode: true });
    stream.on('error', () => undefined);
    stream.destroy(new Error('Syntax error'));
    await new Promise((resolve) => setImmediate(resolve));

    pipeToWriter(stream, writable);

    expect((await outcome).error).toEqual(new Error('Syntax error'));
  });

  it('fails the writer when the stream was closed before it was piped', async () => {
    const { writable, outcome } = createWriter();
    const stream = new PassThrough({ objectMode: true });
    stream.destroy();
    await new Promise((resolve) => setImmediate(resolve));

    pipeToWriter(stream, writable);

    expect((await outcome).error).toEqual(new Error('Query stream was closed before it was read'));
  });
});
