import { Transform, type TransformCallback } from 'node:stream';

/**
 * Node.js' Transform stream DOES NOT handle back pressure.
 *
 * So, I wrote my own.
 *
 * @author Hunter Perrin (SciActive Inc) <hperrin@port87.com>
 * @license Apache-2.0
 */
export class BackPressureTransform {
  readable: Transform;
  writable: Transform;

  constructor(
    transform: (chunk: any) => Promise<any> = async (chunk) => chunk,
    flush: () => Promise<any> = async () => undefined,
  ) {
    const stream = new Transform({
      objectMode: false,

      async transform(
        this: Transform,
        chunk: any,
        _encoding: BufferEncoding,
        callback: TransformCallback,
      ) {
        try {
          const output = await transform(chunk);
          if (output !== undefined && output !== null) {
            this.push(output);
          }
          callback();
        } catch (e: any) {
          callback(e);
        }
      },

      async flush(this: Transform, callback: TransformCallback) {
        try {
          const output = await flush();
          if (output !== undefined && output !== null) {
            this.push(output);
          }
          callback();
        } catch (e: any) {
          callback(e);
        }
      },
    });

    this.readable = stream;
    this.writable = stream;
  }
}

export default BackPressureTransform;
