import assert from "node:assert/strict";
import { describe, it } from "@effect/vitest";

import * as SshRelay from "./SshRelay.ts";

const collect = () => {
  const out: Uint8Array[] = [];
  const err: string[] = [];
  return {
    out,
    err,
    channel: {
      writeStdout: async (data: Uint8Array) => {
        out.push(data.slice());
      },
      writeStderr: async (text: string) => {
        err.push(text);
      },
    },
  };
};

/** Re-chunk a stream into `size`-byte pieces, splitting frames anywhere. */
const rechunk = (stream: ReadableStream<Uint8Array>, size: number) =>
  stream.pipeThrough(
    new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        for (let at = 0; at < chunk.byteLength; at += size) {
          controller.enqueue(chunk.subarray(at, at + size));
        }
      },
    }),
  );

describe("SshRelay", () => {
  it("carries stdout, stderr and the exit status across any chunking", async () => {
    const big = new Uint8Array(70_000).map((_, index) => index % 251);
    for (const size of [1, 3, 4096]) {
      const frames = SshRelay.serve(new ReadableStream(), async (channel) => {
        await channel.writeStdout(Uint8Array.of(1, 2, 3));
        await channel.writeStderr("warning\n");
        await channel.writeStdout(big);
        return 7;
      });
      const sink = collect();
      assert.equal(await SshRelay.deliver(rechunk(frames, size), sink.channel), 7);
      assert.deepEqual(sink.out, [Uint8Array.of(1, 2, 3), big]);
      assert.deepEqual(sink.err, ["warning\n"]);
    }
  });

  it("hands the exec the stdin it was given", async () => {
    const stdin = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(Uint8Array.of(9));
        controller.close();
      },
    });
    const frames = SshRelay.serve(stdin, async (channel) => {
      const { value } = await channel.stdin.getReader().read();
      await channel.writeStdout(value ?? new Uint8Array());
      return 0;
    });
    const sink = collect();
    assert.equal(await SshRelay.deliver(frames, sink.channel), 0);
    assert.deepEqual(sink.out, [Uint8Array.of(9)]);
  });

  it("reports a failed exec as 1, and a stream with no exit frame as 1", async () => {
    const failed = SshRelay.serve(new ReadableStream(), () => Promise.reject(new Error("boom")));
    assert.equal(await SshRelay.deliver(failed, collect().channel), 1);

    const truncated = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(Uint8Array.of(1, 0, 0, 0, 1, 42));
        controller.close();
      },
    });
    const sink = collect();
    assert.equal(await SshRelay.deliver(truncated, sink.channel), 1);
    assert.deepEqual(sink.out, [Uint8Array.of(42)]);
  });
});
