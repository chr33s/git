/**
 * Every Command Layer the application provides, and the services they stand for.
 *
 * Apart from `app.ts` so `app.update.ts` can name what its Commands require
 * without importing the root component that imports it.
 */
import type { Layer } from "effect";
import { Layer as L } from "effect";
import type { Router } from "effect/ui";

import * as code from "./app.command.code.ts";
import * as commands from "./app.command.ts";
import * as detail from "./app.command.detail.ts";
import * as settings from "./app.command.settings.ts";
import * as shell from "./app.command.shell.ts";

export const layer = L.mergeAll(
  shell.layer,
  commands.layer,
  detail.layer,
  settings.layer,
  code.layer,
);

/** What `update` may ask the runtime for: our Commands, and the Router's push. */
export type Services = Layer.Success<typeof layer> | Router.Push;
