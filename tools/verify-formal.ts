#!/usr/bin/env node
/**
 * Model-check every TLA+ model under `formal/` (`npm run verify:formal`).
 *
 * A model is `formal/<area>/<Module>.tla` with `<Module>.cfg` beside it, and
 * optionally more `<Module>.<name>.cfg` for other sizes or settings; each must
 * check with no error. A model may also carry `<Module>.<name>.fails.cfg`:
 * a configuration that demonstrates something the design deliberately does not
 * promise, which must *fail* — if it ever passes, the documented non-guarantee
 * has silently become a guarantee (or the model stopped exploring), and either
 * way the readme beside it is now wrong.
 *
 * Runs everystate, the TLC-compatible checker pinned in devDependencies, so no
 * Java is needed. Exit status follows TLC's: 0 only when every invariant and
 * property holds.
 */
import { spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as path from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../formal/", import.meta.url));
const checker = fileURLToPath(new URL("../node_modules/.bin/everystate", import.meta.url));
const only = process.argv.slice(2);

interface Job {
  readonly dir: string;
  readonly module: string;
  readonly config: string;
  readonly expect: "pass" | "fail";
}

const jobs: Array<Job> = [];
for (const area of fs.readdirSync(root, { withFileTypes: true })) {
  if (!area.isDirectory()) continue;
  const dir = path.join(root, area.name);
  const files = fs.readdirSync(dir);
  for (const file of files) {
    if (!file.endsWith(".tla")) continue;
    const module = file.slice(0, -".tla".length);
    if (only.length > 0 && !only.includes(module) && !only.includes(area.name)) continue;
    for (const config of files.sort()) {
      if (config !== `${module}.cfg` && !config.startsWith(`${module}.`)) continue;
      if (!config.endsWith(".cfg")) continue;
      jobs.push({
        dir,
        module,
        config,
        expect: config.endsWith(".fails.cfg") ? "fail" : "pass",
      });
    }
  }
}

if (jobs.length === 0) {
  console.error(`no models found under ${root}${only.length > 0 ? ` for ${only.join(", ")}` : ""}`);
  process.exit(1);
}

let failed = 0;
for (const job of jobs) {
  const name = `${path.relative(root, job.dir)}/${job.config}`;
  const started = Date.now();
  const run = spawnSync(checker, ["-workers", "auto", "-config", job.config, `${job.module}.tla`], {
    cwd: job.dir,
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
  });
  if (run.error) {
    console.error(`${name}: could not run ${checker}: ${run.error.message}`);
    process.exit(1);
  }
  const seconds = ((Date.now() - started) / 1000).toFixed(1);
  const summary =
    run.stdout
      .split("\n")
      .reverse()
      .find((line) => / distinct states found, /.test(line)) ?? "";
  const verdict = run.stdout.split("\n").find((line) => line.startsWith("Error: ")) ?? "no error";
  const ok = job.expect === "pass" ? run.status === 0 : run.status !== 0 && run.status !== 150;
  console.log(
    `${ok ? "ok  " : "FAIL"} ${name} (expected ${job.expect}; exit ${String(run.status)}, ${seconds}s) ${verdict}${summary === "" ? "" : ` — ${summary}`}`,
  );
  if (!ok) {
    failed += 1;
    process.stdout.write(run.stdout);
    process.stderr.write(run.stderr);
  }
}
process.exit(failed === 0 ? 0 : 1);
