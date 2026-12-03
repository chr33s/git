/**
 * Phosphor Icons (regular), as SVG builders.
 *
 * Drawn from the same SVG source the design uses, so a single `color` on the
 * parent themes every glyph in both palettes. Each asset is a build-time
 * import of a file in this repository holding one `<path>`; its outline is
 * read once and rebuilt as builders, because a view has no way to inject
 * markup and needs none.
 */
import type { Html } from "effect/ui/html";

import arrowRightSvg from "@phosphor-icons/core/regular/arrow-right.svg?raw";
import caretDownSvg from "@phosphor-icons/core/regular/caret-down.svg?raw";
import caretLeftSvg from "@phosphor-icons/core/regular/caret-left.svg?raw";
import clockSvg from "@phosphor-icons/core/regular/clock.svg?raw";
import codeSvg from "@phosphor-icons/core/regular/code.svg?raw";
import copySvg from "@phosphor-icons/core/regular/copy.svg?raw";
import dotsThreeSvg from "@phosphor-icons/core/regular/dots-three.svg?raw";
import fileTextSvg from "@phosphor-icons/core/regular/file-text.svg?raw";
import gearSvg from "@phosphor-icons/core/regular/gear.svg?raw";
import gitBranchSvg from "@phosphor-icons/core/regular/git-branch.svg?raw";
import gitDiffSvg from "@phosphor-icons/core/regular/git-diff.svg?raw";
import magnifyingGlassSvg from "@phosphor-icons/core/regular/magnifying-glass.svg?raw";
import moonSvg from "@phosphor-icons/core/regular/moon.svg?raw";
import pencilSimpleSvg from "@phosphor-icons/core/regular/pencil-simple.svg?raw";
import plusSvg from "@phosphor-icons/core/regular/plus.svg?raw";
import pulseSvg from "@phosphor-icons/core/regular/pulse.svg?raw";
import sunSvg from "@phosphor-icons/core/regular/sun.svg?raw";
import trashSvg from "@phosphor-icons/core/regular/trash.svg?raw";
import treeStructureSvg from "@phosphor-icons/core/regular/tree-structure.svg?raw";
import xSvg from "@phosphor-icons/core/regular/x.svg?raw";

const outline = (markup: string): string => {
  const match = /<path d="([^"]+)"/.exec(markup);
  if (match?.[1] === undefined) throw new Error("icon asset has no <path d>");
  return match[1];
};

const icon = <M>(h: Html.H<M>, markup: string, size: number) =>
  h.span.class("gp-icon").children(
    h.svg
      .attrs({
        width: String(size),
        height: String(size),
        "aria-hidden": "true",
        viewBox: "0 0 256 256",
        fill: "currentColor",
      })
      .children(h.path.attr("d", outline(markup))),
  );

/** The git+ mark: four dots, the first in accent, the last in the text colour. */
export const logo = <M>(h: Html.H<M>, size = 15) => {
  const dot = (cx: string, cy: string, fill: string) => h.circle.attrs({ cx, cy, r: "1.7", fill });
  return h.span.class("gp-icon").children(
    h.svg
      .attrs({
        width: String(size),
        height: String(size),
        viewBox: "0 0 16 16",
        fill: "none",
        "aria-hidden": "true",
      })
      .children(
        dot("4", "4", "var(--gp-accent)"),
        dot("12", "4", "var(--gp-fg-faint)"),
        dot("4", "12", "var(--gp-fg-faint)"),
        dot("12", "12", "var(--gp-fg)"),
      ),
  );
};

export const search = <M>(h: Html.H<M>, size = 14) => icon(h, magnifyingGlassSvg, size);

export const activity = <M>(h: Html.H<M>, size = 16) => icon(h, pulseSvg, size);

export const code = <M>(h: Html.H<M>, size = 16) => icon(h, codeSvg, size);

export const tasks = <M>(h: Html.H<M>, size = 16) => icon(h, treeStructureSvg, size);

export const settings = <M>(h: Html.H<M>, size = 16) => icon(h, gearSvg, size);

export const branch = <M>(h: Html.H<M>, size = 13) => icon(h, gitBranchSvg, size);

export const chevronDown = <M>(h: Html.H<M>, size = 10) => icon(h, caretDownSvg, size);

export const chevronLeft = <M>(h: Html.H<M>, size = 12) => icon(h, caretLeftSvg, size);

export const arrowRight = <M>(h: Html.H<M>, size = 13) => icon(h, arrowRightSvg, size);

export const plus = <M>(h: Html.H<M>, size = 15) => icon(h, plusSvg, size);

export const ellipsis = <M>(h: Html.H<M>, size = 15) => icon(h, dotsThreeSvg, size);

export const clock = <M>(h: Html.H<M>, size = 13) => icon(h, clockSvg, size);

export const copy = <M>(h: Html.H<M>, size = 13) => icon(h, copySvg, size);

export const pencil = <M>(h: Html.H<M>, size = 13) => icon(h, pencilSimpleSvg, size);

export const diff = <M>(h: Html.H<M>, size = 13) => icon(h, gitDiffSvg, size);

export const close = <M>(h: Html.H<M>, size = 13) => icon(h, xSvg, size);

export const trash = <M>(h: Html.H<M>, size = 13) => icon(h, trashSvg, size);

export const document_ = <M>(h: Html.H<M>, size = 13) => icon(h, fileTextSvg, size);

export const sun = <M>(h: Html.H<M>, size = 14) => icon(h, sunSvg, size);

export const moon = <M>(h: Html.H<M>, size = 14) => icon(h, moonSvg, size);
