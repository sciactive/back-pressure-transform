import { PassThrough, Writable } from 'node:stream';
import { finished, pipeline } from 'node:stream/promises';
import fsp from 'node:fs/promises';

import BackPressureTransform from '.';

describe('BackPressureTransform', () => {
  it('transforms a stream', async () => {
    const stream = new PassThrough();

    const transform = new BackPressureTransform(async (chunk: Buffer) => {
      return Buffer.from(chunk.toString('utf8').toUpperCase(), 'utf8');
    });

    const closed = finished(transform.readable, { cleanup: true });
    const pipePromise = pipeline(stream, transform.writable);

    let output = '';
    transform.readable.on('data', (chunk: Buffer) => {
      output += chunk.toString('utf8');
    });

    stream.write(Buffer.from('Hello, world.', 'utf8'));
    stream.end();

    await pipePromise;
    await closed;

    expect(output).toEqual('HELLO, WORLD.');
  });

  it('performs a flush', async () => {
    const stream = new PassThrough();

    const transform = new BackPressureTransform(
      async (chunk: Buffer) => {
        return Buffer.from(chunk.toString('utf8').toUpperCase(), 'utf8');
      },
      async () => {
        return Buffer.from(' The end.', 'utf8');
      },
    );

    const closed = finished(transform.readable, { cleanup: true });
    const pipePromise = pipeline(stream, transform.writable);

    let output = '';
    transform.readable.on('data', (chunk: Buffer) => {
      output += chunk.toString('utf8');
    });

    stream.write(Buffer.from('Hello, world.', 'utf8'));
    stream.end();

    await pipePromise;
    await closed;

    expect(output).toEqual('HELLO, WORLD. The end.');
  });

  it('waits for back pressured stream to flush', async () => {
    // First read from urandom unthrottled.
    const unrestrictedHandle = await fsp.open('/dev/urandom', 'r');
    const unrestrictedStream = unrestrictedHandle.createReadStream({
      highWaterMark: 256,
    });
    const unrestrictedSink = new Writable({
      highWaterMark: 256,
      write(chunk: Buffer, _encoding, callback) {
        unrestrictedBytesTransformed += chunk.length;
        callback();
      },
    });
    const unrestrictedAbort = new AbortController();

    let unrestrictedBytesTransformed = 0;

    const unrestrictedPipeline = pipeline(unrestrictedStream, unrestrictedSink, {
      signal: unrestrictedAbort.signal,
    }).catch((err: any) => {
      if (err?.name !== 'AbortError') {
        throw err;
      }
    });

    await new Promise((resolve) => setTimeout(resolve, 500));
    unrestrictedAbort.abort();
    await unrestrictedPipeline;
    await unrestrictedHandle.close().catch(() => {});

    // Now read from urandom, and throttle the stream by applying back pressure.
    const handle = await fsp.open('/dev/urandom', 'r');
    const stream = handle.createReadStream({
      highWaterMark: 256,
    });
    const abort = new AbortController();
    const timers = new Set<ReturnType<typeof setTimeout>>();

    let bytesTransformed = 0;
    const transform = new BackPressureTransform(async (chunk: Buffer) => {
      bytesTransformed += chunk.length;
      return chunk;
    });

    const sink = new Writable({
      highWaterMark: 256,
      write(_chunk: Buffer, _encoding: any, callback: any) {
        const timer = setTimeout(() => {
          timers.delete(timer);
          callback();
        }, 10);
        timers.add(timer);
      },
    });

    // Pipe stream to transform.writable and transform.readable to slow sink.
    const upstreamPipeline = pipeline(stream, transform.writable, {
      signal: abort.signal,
    }).catch((err: any) => {
      if (err?.name !== 'AbortError') {
        throw err;
      }
    });

    const downstreamPipeline = pipeline(transform.readable, sink, {
      signal: abort.signal,
    }).catch((err: any) => {
      if (err?.name !== 'AbortError') {
        throw err;
      }
    });

    await new Promise((resolve) => setTimeout(resolve, 500));

    for (const timer of timers) {
      clearTimeout(timer);
    }
    timers.clear();

    abort.abort();
    transform.readable.destroy();

    await Promise.all([upstreamPipeline, downstreamPipeline]);
    await handle.close().catch(() => {});

    expect(stream.bytesRead).toBeGreaterThan(0);
    expect(stream.bytesRead).toBeLessThan(unrestrictedStream.bytesRead);

    expect(bytesTransformed).toBeGreaterThan(0);
    expect(bytesTransformed).toBeLessThanOrEqual(stream.bytesRead);
    expect(bytesTransformed).toBeLessThan(unrestrictedBytesTransformed / 10);
  });
});
