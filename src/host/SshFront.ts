/**
 * One SSH connection, on any host. A fresh `SshServer` per connection, so the
 * key a connection logged in with is known to its execs: `onAuth` is not told
 * which connection it is answering for.
 *
 * Any key that proves possession logs in. What it may do is each repository's
 * answer, asked per exec by `exec`, exactly as HTTP asks per request.
 */
import { type Identity, SshServer, type SshSocket } from "@chr33s/ssh";
import { Effect } from "effect";

import { type Fingerprint, fingerprintOf } from "../crypto/SshSignature.ts";
import * as Ssh from "../server/Ssh.ts";

export interface Exec {
  readonly exec: Ssh.Exec;
  /** The key this connection proved it holds. */
  readonly key: Fingerprint;
  readonly gitProtocol: string | undefined;
  readonly channel: Ssh.Channel;
}

/** Serve one connection until it closes. */
export const handle = (
  socket: SshSocket,
  options: {
    readonly hostKey: Identity;
    /** Serves one exec; resolves to its exit status. */
    readonly exec: (input: Exec) => Promise<number>;
  },
): Promise<void> => {
  let key: Fingerprint | null = null;
  const server = new SshServer({
    hostKeys: [options.hostKey],
    authMethods: ["publickey"],
    onAuth: async (ctx) => {
      if (ctx.method !== "publickey") return { ok: false };
      // An unsigned probe asks whether the key is acceptable; any key is.
      if (!ctx.hasSignature) return { ok: true };
      if (!(await ctx.verify())) return { ok: false };
      key = await Effect.runPromise(fingerprintOf(ctx.blob));
      return { ok: true };
    },
    onSession: (session) => {
      session.onExec = async (command, channel) => {
        const exec = Ssh.parseExec(command);
        if (exec === null || key === null) {
          await channel.writeStderr(`not a git command: ${command.slice(0, 80)}\n`);
          await channel.exit(128);
          return;
        }
        const gitProtocol = session.env.get("GIT_PROTOCOL");
        const code = await options.exec({ exec, key, gitProtocol, channel }).catch(() => 1);
        await channel.exit(code);
      };
    },
  });
  return server.handle(socket);
};
