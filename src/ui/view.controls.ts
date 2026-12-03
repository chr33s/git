/**
 * The kit's dialog, drawn once in the application's own markup.
 *
 * `effect/ui/kit` `Dialog` owns the modality — trigger wiring, focus trap,
 * Escape and outside-press dismissal, focus return — and this owns only the
 * classes and the frame. Whether the dialog is open is `model.controls`, so a
 * close request is a message `update` may refuse, and the caller owns the
 * form.
 */
import type { View } from "effect/ui";
import type { Html } from "effect/ui/html";
import { Dialog, RadioGroup } from "effect/ui/kit";

import { AppMessage } from "./app.message.ts";
import type { Model } from "./app.model.ts";
import { DIALOG_IDS, type DialogName } from "./controls.ts";

/** The parts of an open dialog, which the caller applies to its own builders. */
export type DialogParts = Parameters<
  NonNullable<Parameters<typeof Dialog<AppMessage>>[1]["view"]>
>[0];

export const modal = <C extends View.Children<AppMessage>>(
  h: Html.H<AppMessage>,
  model: Model,
  name: DialogName,
  className: string,
  trigger: (dialog: DialogParts) => View.Input<AppMessage>,
  content: (dialog: DialogParts) => C,
) =>
  Dialog(h, {
    key: name,
    props: { open: model.controls.dialogs[name], id: DIALOG_IDS[name] },
    onEmit: {
      RequestedOpen: () => AppMessage.ClickedOpenDialog({ name }),
      RequestedClose: ({ reason }) => AppMessage.RequestedCloseDialog({ name, reason }),
      Settled: () => undefined,
    },
    view: (dialog) =>
      h.div
        .class(className)
        .children(
          trigger(dialog),
          dialog
            .portal(h.div)
            ?.children(
              dialog.backdrop(h.div.class("gp-dialog-backdrop")),
              dialog
                .viewport(h.div.class("gp-dialog-root"))
                .children(dialog.popup(h.div.class("gp-dialog")).children(content(dialog))),
            ),
        ),
  });

/**
 * The segmented control: a kit radio group drawn as the `gp-segmented` strip.
 *
 * Which segment is picked is the caller's Model, and picking asks for a
 * message through `pick`. `data-active` marks the picked segment for the
 * stylesheet. Because `Picked` carries a bare string, the value is narrowed by
 * looking it up in `options`, which also drops anything the group was never
 * given.
 */
export const segmented = <V extends string>(
  h: Html.H<AppMessage>,
  config: {
    readonly key: string;
    readonly label: string;
    readonly value: V;
    readonly options: ReadonlyArray<{ readonly value: V; readonly label: string }>;
    readonly pick: (value: V) => AppMessage;
  },
) =>
  RadioGroup(h, {
    key: config.key,
    props: { value: config.value, items: config.options.map(({ value }) => ({ value })) },
    onEmit: {
      Picked: ({ value }) => {
        const option = config.options.find((candidate) => candidate.value === value);
        return option === undefined ? undefined : config.pick(option.value);
      },
    },
    view: (group) =>
      group
        .root(h.div.class("gp-segmented").attr("aria-label", config.label))
        .attr("aria-orientation", "horizontal")
        .children(
          config.options.map((option) =>
            group
              .radio({
                element: h.button
                  .class("gp-segment")
                  .attr("value", option.value)
                  .attr("data-active", option.value === config.value ? "" : undefined),
                value: option.value,
              })
              .children(h.span(option.label)),
          ),
        ),
  });
