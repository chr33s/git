import assert from "node:assert/strict";
import { describe, it } from "@effect/vitest";

import * as Ssh from "./Ssh.ts";

describe("Ssh.parseExec", () => {
  it("unquotes git's sq_quote, including quotes and bangs in the path", () => {
    assert.deepEqual(Ssh.parseExec("git-upload-pack '/srv/a.git'"), {
      service: "git-upload-pack",
      path: "/srv/a.git",
    });
    assert.deepEqual(Ssh.parseExec(`git-receive-pack 'it'\\''s'\\!'.git'`), {
      service: "git-receive-pack",
      path: "it's!.git",
    });
  });

  it("refuses anything that is not exactly a git service and one quoted path", () => {
    for (const command of [
      "git-upload-pack /srv/a.git",
      "git-upload-archive '/srv/a.git'",
      "git-upload-pack '/srv/a.git'; rm -rf /",
      "git-upload-pack 'a' 'b'",
      "sh -c 'git-upload-pack x'",
    ]) {
      assert.equal(Ssh.parseExec(command), null, command);
    }
  });
});

describe("Ssh.versionOf", () => {
  it("reads version=2 among GIT_PROTOCOL's colon-separated values", () => {
    assert.equal(Ssh.versionOf("version=2"), 2);
    assert.equal(Ssh.versionOf("foo=bar:version=2"), 2);
    assert.equal(Ssh.versionOf("version=1"), 0);
    assert.equal(Ssh.versionOf(undefined), 0);
  });
});
