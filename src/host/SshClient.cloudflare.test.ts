import assert from "node:assert/strict";
import { describe, it } from "@effect/vitest";

import { destinations } from "./SshClient.cloudflare.ts";

describe("GIT_EGRESS_TRUSTED_SSH", () => {
  it("normalises names to host:port, port 22 by default", () => {
    assert.deepEqual(
      [...destinations(["GitHub.com", "git.example.com:2222"])],
      ["github.com:22", "git.example.com:2222"],
    );
  });

  it("refuses addresses, localhost, and anything that is not a name", () => {
    for (const value of [
      "127.0.0.1",
      "10.0.0.1:22",
      "localhost",
      "box.localhost",
      "[::1]:22",
      "ssh://github.com",
      "github.com:0",
      "github.com:70000",
      "*.example.com",
    ]) {
      assert.throws(() => destinations([value]), /outbound network policy/, value);
    }
  });
});
