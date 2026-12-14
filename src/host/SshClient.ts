/**
 * `client/SshTransport` over `@chr33s/ssh`, given a way to dial. Each exec logs
 * in with the key it is handed and accepts only the host keys pinned beside it;
 * nothing is trusted on first sight. The dial is the host's, and so is the
 * outbound policy it enforces: `SshClient.node.ts` and
 * `SshClient.cloudflare.ts`.
 */
import { Client, type Identity, parsePrivateKey, type SshSocket } from "@chr33s/ssh";

import { SshTransport } from "../client/Ssh.ts";

export type Dial = (host: string, port: number) => Promise<SshSocket>;

export const make = (dial: Dial): SshTransport["Service"] => {
  // Parsing a key derives it through WebCrypto; a remote's key is reused.
  const identities = new Map<string, Promise<Identity>>();
  const identityOf = (text: string) => {
    let parsed = identities.get(text);
    if (parsed === undefined) {
      parsed = parsePrivateKey(text);
      identities.set(text, parsed);
      parsed.catch(() => identities.delete(text));
    }
    return parsed;
  };
  return SshTransport.of({
    exec: async (target, command, env, credentials) => {
      const pinned = new Set(credentials.hostKeys);
      const client = await Client.connect(await dial(target.host, target.port), {
        username: target.user ?? "git",
        identity: await identityOf(credentials.identity),
        hostKey: (info) => pinned.has(info.fingerprint),
      });
      try {
        const stream = await client.execStream(command, { env: { ...env } });
        return {
          stdin: stream.stdin,
          stdout: stream.stdout,
          close: async () => {
            await stream.close().catch(() => undefined);
            await client.close();
          },
        };
      } catch (cause) {
        await client.close().catch(() => undefined);
        throw cause;
      }
    },
  });
};
