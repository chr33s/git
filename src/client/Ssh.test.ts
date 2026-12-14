import assert from "node:assert/strict";
import { describe, it } from "@effect/vitest";

import * as Server from "../server/Ssh.ts";
import * as Ssh from "./Ssh.ts";

describe("client Ssh", () => {
  it("reads user, host, port and path from an ssh:// URL", () => {
    assert.deepEqual(Ssh.targetOf("ssh://git@example.com/org/repo.git"), {
      host: "example.com",
      port: 22,
      user: "git",
      path: "/org/repo.git",
    });
    assert.deepEqual(Ssh.targetOf("ssh://[::1]:2222/repo"), {
      host: "::1",
      port: 2222,
      user: undefined,
      path: "/repo",
    });
    for (const url of [
      "https://example.com/repo",
      "ssh://example.com",
      "ssh://example.com/",
      "git@example.com:repo",
    ]) {
      assert.equal(Ssh.targetOf(url), null, url);
    }
  });

  it("quotes the path so the server's parser reads it back exactly", () => {
    for (const path of ["/a/b.git", "/it's here!.git", "/x'!'y"]) {
      assert.deepEqual(Server.parseExec(Ssh.command("git-upload-pack", path)), {
        service: "git-upload-pack",
        path,
      });
    }
  });
});
