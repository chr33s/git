/**
 * A `GIT_SSH_COMMAND` for interop suites: serves the remote command on this
 * process's stdio through `Ssh.serve`, with no SSH in between. The last
 * argument is the command git asked for; host and options are ignored.
 *
 * The repository is the exec's path on disk, served with anonymous writes,
 * like `serve --open`.
 */
import { Config, Effect, Layer } from "effect";

import { stores } from "../git/Node.ts";
import * as Repository from "../git/Repository.ts";
import * as Policy from "../server/Policy.ts";
import * as Ssh from "../server/Ssh.ts";

const command = process.argv.at(-1) ?? "";
const exec = Ssh.parseExec(command);
if (exec === null) {
  process.stderr.write(`not a git command: ${command}\n`);
  process.exit(128);
}

const written =
  (stream: NodeJS.WriteStream) =>
  (data: Uint8Array | string): Promise<void> =>
    new Promise((resolve, reject) => {
      stream.write(data, (error) => (error ? reject(error) : resolve()));
    });

const chunks: AsyncIterator<Buffer> = process.stdin[Symbol.asyncIterator]();
const channel: Ssh.Channel = {
  stdin: new ReadableStream<Uint8Array>({
    async pull(controller) {
      const next = await chunks.next();
      if (next.done === true) controller.close();
      else controller.enqueue(new Uint8Array(next.value));
    },
  }),
  writeStdout: written(process.stdout),
  writeStderr: written(process.stderr),
};

const layer = Repository.layer.pipe(
  Layer.provide(Repository.hooksNoop),
  Layer.provideMerge(stores(exec.path)),
  Layer.provideMerge(Policy.anonymousWrites(true)),
);

const code = await Effect.runPromise(
  Effect.gen(function* () {
    const gitProtocol = yield* Config.String("GIT_PROTOCOL").pipe(Config.withDefault(""));
    return yield* Ssh.serve(channel, exec, gitProtocol);
  }).pipe(Effect.provide(layer)),
);
// Every write above was awaited, so nothing is left buffered for stdout.
process.exit(code);
