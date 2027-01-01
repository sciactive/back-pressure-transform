import { Readable, Writable } from 'node:stream';

/**
 * Node.js' Transform stream DOES NOT handle back pressure.
 *
 * So, I wrote my own.
 *
 * @author Hunter Perrin (SciActive Inc) <hperrin@port87.com>
 * @license Apache-2.0
 */
export class BackPressureTransform {
  readable: Readable;
  writable: Writable;

  constructor(
    transform: (chunk: any) => Promise<any> = async (chunk) => chunk,
    flush: () => Promise<any> = async () => null,
  ) {
    let writeCallback: ((error?: Error | null | undefined) => void) | null = null;

    const releaseWrite = (err?: Error | null) => {
      if (!writeCallback) {
        return;
      }
      const callback = writeCallback;
      writeCallback = null;
      callback(err);
    };

    const readable = new Readable({
      read(_size) {
        releaseWrite();
      },
    });
    this.readable = readable;

    readable.on('error', (err) => {
      releaseWrite(err);
      if (!writable.destroyed) {
        writable.destroy(err);
      }
    });

    readable.on('close', () => {
      releaseWrite();
    });

    const writable = new Writable({
      async write(chunk, _encoding, callback) {
        if (readable.destroyed || readable.readableEnded) {
          callback();
          return;
        }

        let output: any;
        try {
          output = await transform(chunk);
        } catch (err: any) {
          callback(err);
          return;
        }

        if (readable.destroyed || readable.readableEnded) {
          callback();
          return;
        }

        if (output == null || readable.push(output)) {
          callback();
        } else {
          writeCallback = callback;
        }
      },

      async final(callback) {
        let output: any;
        try {
          output = await flush();
        } catch (err: any) {
          releaseWrite(err);
          callback(err);
          return;
        }

        if (!readable.destroyed && !readable.readableEnded) {
          if (output != null) {
            readable.push(output);
          }
          readable.push(null);
        }

        releaseWrite();
        callback();
      },
    });
    this.writable = writable;

    writable.on('error', (err) => {
      releaseWrite(err);
      if (!readable.destroyed) {
        readable.destroy(err);
      }
    });
  }
}

export default BackPressureTransform;
