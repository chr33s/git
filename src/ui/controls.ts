/**
 * The kit controls this application draws, and the Model they are controlled by.
 *
 * `effect/ui/kit` components are controlled: whether a dialog or menu is open
 * lives in our Model and the kit only asks for changes, so there is no child
 * state to fold. Which tab, segment or zoom is selected already lives in its
 * screen's Model (`detailScreen.tab`, `tasksScreen.filter`,
 * `activityScreen.zoom`), which is where `update` and the tests read it.
 */
import { Schema } from "effect";

export const DialogName = Schema.Literals(["newTask", "newBranch", "clone", "propose"]);
export type DialogName = typeof DialogName.Type;
export const MenuName = Schema.Literals(["explorer", "branch"]);
export type MenuName = typeof MenuName.Type;

/** The DOM id of each control, for `Dom.focus` selectors and the verifier. */
export const DIALOG_IDS = {
  newTask: "gp-new-task-dialog",
  newBranch: "gp-new-branch-dialog",
  clone: "gp-clone-dialog",
  propose: "gp-propose-dialog",
} as const satisfies Record<DialogName, string>;

export const Model = Schema.Struct({
  /** Bumped by each search keystroke, so only the latest debounce acts. */
  searchVersion: Schema.Finite,
  dialogs: Schema.Struct({
    newTask: Schema.Boolean,
    newBranch: Schema.Boolean,
    clone: Schema.Boolean,
    propose: Schema.Boolean,
  }),
  menus: Schema.Struct({ explorer: Schema.Boolean, branch: Schema.Boolean }),
});
export type Model = typeof Model.Type;

export const init = (): Model => ({
  searchVersion: 0,
  dialogs: { newTask: false, newBranch: false, clone: false, propose: false },
  menus: { explorer: false, branch: false },
});
