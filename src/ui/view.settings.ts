/**
 * Settings.
 *
 * Everything the JSON API can administer, one card per concern: identity,
 * branches (list, delete, and `reset` — moving a ref is administration, not
 * authoring), tags, remotes with their sync verbs, webhooks, maintenance, and
 * the branch policy the repository actually enforces.
 *
 * Switches read their checked state from the Model and report toggles through
 * the application's Messages.
 * The danger zone is the one section the server has no endpoint for, and it
 * says so rather than pretending — its buttons are disabled.
 *
 * Every action reports its outcome into the card that asked for it, in one
 * line, whether it landed or refused — an admin screen that swallows a policy
 * refusal teaches its reader the wrong lesson.
 */
import type { View } from "effect/ui";
import type { Html } from "effect/ui/html";
import { Switch } from "effect/ui/kit";

import * as AsyncData from "./async-data.ts";
import { AppMessage } from "./app.message.ts";
import type { Model, SettingsData, SettingsFailure } from "./app.model.ts";
import { subjectOf } from "./app.model.ts";
import { AdminAction, headRef, short } from "./settings.ts";

type H = Html.H<AppMessage>;

/**
 * Why a card cannot answer, in the right words.
 *
 * A refusal names the cure, an outage names the fault. Conflating the two sent
 * operators of private repositories debugging a network that was fine.
 */
const unavailable = (failure: SettingsFailure | null, fallback: string): string =>
  failure === "Denied"
    ? "— this repository requires authentication; grant this browser's key to administer it."
    : failure === "Offline"
      ? "— the git+ API is not reachable."
      : `— ${fallback}.`;

/**
 * Whether the last read failed, whatever the screen is still showing.
 *
 * A card is drawn from the answer it holds and acts through the answer it
 * trusts, and after a failed refresh those are not the same thing: the lists
 * are the ones read a moment ago, and nothing on the screen may be acted on
 * until a read confirms them.
 */
const unconfirmed = (model: Model): boolean =>
  AsyncData.getError(model.settingsScreen.data)._tag === "Some";

/**
 * Whether the cards take an action now.
 *
 * Not while one is out, and not while a read is: an action started under a
 * read would be painted over by that read's older answer. `update` refuses
 * both too; this is what keeps the buttons from looking as if they would work.
 */
const locked = (model: Model): boolean =>
  model.settingsScreen.busy || AsyncData.isPending(model.settingsScreen.data);

/** A card's list, or why it is empty — offline and empty read differently. */
const rows = <A>(
  h: H,
  model: Model,
  items: readonly A[],
  row: (item: A) => View.Content<AppMessage>,
) => {
  const failure = AsyncData.getError(model.settingsScreen.data);
  // Only when there is nothing else to show. A refresh that failed over an
  // answer the screen already had is `Stale`, and the operator is better
  // served by the branches it read a moment ago — with every button beside
  // them disabled — than by being told the repository is unreachable and
  // shown nothing.
  if (failure._tag === "Some" && items.length === 0) {
    return h.div.class("gp-field-value").children(unavailable(failure.value, "unavailable"));
  }
  if (items.length === 0) return h.div.class("gp-field-value").children("None yet.");
  return h.div.class("gp-admin-list").children(items.map(row));
};

/** The one-line outcome of the card's last action. */
const outcome = (h: H, model: Model, card: string) => {
  const note = model.settingsScreen.notes[card];
  return note === undefined
    ? undefined
    : h.p.class("gp-admin-note").attr("data-card-note", card).children(note);
};

/** A controlled text input that reports its edits as `ChangedSettingsField`. */
const text = (
  h: H,
  field: keyof Model["settingsScreen"]["forms"],
  value: string,
  attrs: Html.Attributes,
  className = "gp-input",
) =>
  h.input
    .class(className)
    .value(value)
    .on("input", ({ value: next }) => AppMessage.ChangedSettingsField({ field, value: next }))
    .attrs(attrs);

const general = (h: H, model: Model, data: SettingsData | null) =>
  h.section
    .class("gp-setting-card")
    .children(
      h.h2.class("gp-setting-title").children("General"),
      h.div.class("gp-field-label").children("Repository name"),
      h.div.class("gp-field-value").children(model.repo),
      h.div
        .class("gp-field-label")
        .children(
          "Default branch",
          (data?.branches.length ?? 0) > 1 &&
            h.span.class("gp-field-note").children(` of ${String(data?.branches.length ?? 0)}`),
        ),
      h.div.class("gp-field-value").children(data?.defaultBranch ?? "—"),
    );

/**
 * Who the server says is asking, in full.
 *
 * The rail shows only the subject; this card shows what that identity may
 * actually do — which matters now that the UI writes commits and moves refs.
 */
const identity = (h: H, model: Model) => {
  const key = model.settingsScreen.browserKey;
  const viewer = AsyncData.getOrElse(model.viewer, () => null);
  const verdicts = viewer === null ? [] : Object.entries(viewer.branches);
  return h.section
    .class("gp-setting-card")
    .attr("data-card", "identity")
    .children(
      h.h2.class("gp-setting-title").attr("data-with-hint", "").children("Identity"),
      h.p
        .class("gp-setting-hint")
        .children("What ", h.code.children("/whoami"), " answers for this session."),
      h.div.class("gp-field-label").children("Subject"),
      h.div.class("gp-field-value").children(subjectOf(model) ?? "anonymous"),
      h.div.class("gp-field-label").children("Member"),
      // Not a bare "no": the server says *why* it is no — a repository with
      // no genesis has no membership to grant — and that sentence is what
      // tells an operator whether to grant a key or to create a genesis.
      h.div
        .class("gp-field-value")
        .children(viewer === null ? "—" : viewer.member ? "yes" : (viewer.why ?? "no")),
      h.div.class("gp-field-label").children("Capabilities"),
      h.div
        .class("gp-field-value")
        .children(
          viewer === null || viewer.capabilities.length === 0
            ? "none"
            : viewer.capabilities.join(", "),
        ),
      ...(viewer?.expiresAt == null
        ? []
        : [
            h.div.class("gp-field-label").children("Grant expires"),
            h.div.class("gp-field-value").children(viewer.expiresAt),
          ]),
      ...(viewer?.trust == null
        ? []
        : [
            h.div.class("gp-field-label").children("Trust freshness"),
            h.div
              .class("gp-field-value")
              .children(
                `${viewer.trust.fresh ? "fresh" : (viewer.trust.reason ?? "stale")} — bounded to ${String(viewer.trust.maxTrustAgeSeconds)}s`,
              ),
          ]),
      ...(viewer?.budget == null
        ? []
        : [
            h.div.class("gp-field-label").children("Usage budget"),
            h.div
              .class("gp-field-value")
              .children(
                `${String(viewer.budget.usedTokens)} of ${String(viewer.budget.maxUsageTokens)} tokens used in ${String(viewer.budget.windowSeconds)}s — ${String(viewer.budget.remainingTokens)} left`,
              ),
          ]),
      h.div.class("gp-field-label").children("Browser signing key"),
      ...(key === null
        ? [h.div.class("gp-field-value").children("—")]
        : [
            h.div.class("gp-field-value").children(key.fingerprint),
            h.div.class("gp-field-value gp-field-value--row").children(
              h.input
                .class("gp-input")
                .attr("readonly", "")
                .attr("aria-label", "Browser public key")
                .value(key.publicKey),
              h.button
                .class("gp-btn-quiet")
                .attr("type", "button")
                .on("click", AppMessage.ClickedCopyBrowserKey({ text: key.publicKey }))
                .children("Copy"),
            ),
            key.note !== null && h.p.class("gp-notice").attr("data-error", "").children(key.note),
            h.p
              .class("gp-setting-hint")
              .children(
                "Hub events this browser writes are signed with this key. Grant it membership with ",
                h.code.children("git+ hub grant"),
                " to have a repository with a genesis accept them.",
              ),
          ]),
      ...(verdicts.length === 0
        ? []
        : [
            h.div.class("gp-field-label").children("Branch verdicts"),
            ...verdicts.map(([name, verdict]) =>
              h.div
                .class("gp-field-value")
                .children(
                  `${name}: push ${verdict.push}${verdict.why.length === 0 ? "" : ` — ${verdict.why.join("; ")}`}`,
                ),
            ),
          ]),
    );
};

const branches = (h: H, model: Model, data: SettingsData | null) => {
  const busy = locked(model);
  const offline = data === null || unconfirmed(model);
  const fallback = data?.defaultBranch ?? null;
  return h.section
    .class("gp-setting-card")
    .attr("data-card", "branches")
    .children(
      h.h2.class("gp-setting-title").attr("data-with-hint", "").children("Branches"),
      h.p
        .class("gp-setting-hint")
        .children(
          "Delete removes the ref; move is ",
          h.code.children("reset"),
          " — it points a branch at any commit or ref, and the reflog below remembers where it was.",
        ),
      rows(h, model, data?.branches ?? [], (ref) =>
        h.div.class("gp-admin-row").children(
          h.span.class("gp-admin-name").children(short(ref.name)),
          h.span.class("gp-sha").children(ref.oid.slice(0, 7)),
          h.button
            .class("gp-btn-quiet")
            .attr("type", "button")
            .disabled(busy || offline || short(ref.name) === fallback)
            .attr(
              "title",
              short(ref.name) === fallback ? "The default branch stays" : "Delete this branch",
            )
            .on(
              "click",
              AppMessage.SubmittedAdmin({
                action: AdminAction.DeleteBranch({ name: short(ref.name) }),
              }),
            )
            .children("Delete"),
        ),
      ),
      h.form
        .class("gp-admin-form")
        .on(
          "submit",
          AppMessage.SubmittedAdmin({
            action: AdminAction.ResetBranch({
              ref: model.settingsScreen.forms.resetRef,
              to: model.settingsScreen.forms.resetTo,
            }),
          }),
        )
        .children(
          h.select
            .class("gp-input gp-admin-select")
            .attr("name", "ref")
            .attr("aria-label", "Branch to move")
            .value(model.settingsScreen.forms.resetRef)
            .on("change", ({ value }) =>
              AppMessage.ChangedSettingsField({ field: "resetRef", value }),
            )
            .children(
              (data?.branches ?? []).map((ref) =>
                h.option.attr("value", short(ref.name)).children(short(ref.name)),
              ),
            ),
          text(h, "resetTo", model.settingsScreen.forms.resetTo, {
            name: "to",
            required: "",
            autocomplete: "off",
            spellcheck: "false",
            placeholder: "move to — an oid or a ref",
            "aria-label": "Target commit or ref",
          }),
          h.button
            .class("gp-btn-quiet")
            .attr("type", "submit")
            .disabled(busy || offline)
            .children("Move"),
        ),
      outcome(h, model, "branches"),
    );
};

const tags = (h: H, model: Model, data: SettingsData | null) => {
  const busy = locked(model);
  const offline = data === null || unconfirmed(model);
  const target = data?.defaultBranch ?? null;
  return h.section
    .class("gp-setting-card")
    .attr("data-card", "tags")
    .children(
      h.h2.class("gp-setting-title").attr("data-with-hint", "").children("Tags"),
      h.p
        .class("gp-setting-hint")
        .children("A message makes the tag annotated; none makes it lightweight."),
      rows(h, model, data?.tags ?? [], (ref) =>
        h.div.class("gp-admin-row").children(
          h.span.class("gp-admin-name").children(short(ref.name)),
          h.span.class("gp-sha").children(ref.oid.slice(0, 7)),
          h.button
            .class("gp-btn-quiet")
            .attr("type", "button")
            .disabled(busy || offline)
            .on(
              "click",
              AppMessage.SubmittedAdmin({
                action: AdminAction.DeleteTag({ name: short(ref.name) }),
              }),
            )
            .children("Delete"),
        ),
      ),
      h.form
        .class("gp-admin-form")
        .on(
          "submit",
          AppMessage.SubmittedAdmin({
            action: AdminAction.CreateTag({
              name: model.settingsScreen.forms.tagName,
              target: headRef(target ?? ""),
              message: model.settingsScreen.forms.tagMessage,
            }),
          }),
        )
        .children(
          text(h, "tagName", model.settingsScreen.forms.tagName, {
            name: "name",
            required: "",
            autocomplete: "off",
            spellcheck: "false",
            placeholder: "v1.0.0",
            "aria-label": "Tag name",
          }),
          text(h, "tagMessage", model.settingsScreen.forms.tagMessage, {
            name: "message",
            autocomplete: "off",
            placeholder: "message (optional)",
            "aria-label": "Tag message",
          }),
          h.button
            .class("gp-btn-quiet")
            .attr("type", "submit")
            .disabled(busy || offline || target === null)
            .children(`Tag ${target ?? "the tip"}`),
        ),
      outcome(h, model, "tags"),
    );
};

const remotes = (h: H, model: Model, data: SettingsData | null) => {
  const busy = locked(model);
  const offline = data === null || unconfirmed(model);
  const branch = data?.defaultBranch ?? null;
  return h.section
    .class("gp-setting-card")
    .attr("data-card", "remotes")
    .children(
      h.h2.class("gp-setting-title").attr("data-with-hint", "").children("Remotes"),
      h.p
        .class("gp-setting-hint")
        .children(
          "Registered once, then fetched, pushed or pulled by name — a stored credential never comes back out.",
        ),
      rows(h, model, data?.remotes ?? [], (remote) =>
        h.div
          .class("gp-admin-row")
          .attr("data-wide", "")
          .children(
            h.span.class("gp-admin-name").children(remote.name),
            h.span.class("gp-admin-url").attr("title", remote.url).children(remote.url),
            remote.has_credential && h.span.class("gp-field-note").children("credential"),
            remote.has_key && h.span.class("gp-field-note").children("key"),
            remote.sync !== null &&
              h.span
                .class("gp-field-note")
                .attr("title", "Standing sync instruction")
                .children(remote.sync.mode),
            h.span.class("gp-admin-actions").children(
              h.button
                .class("gp-btn-quiet")
                .attr("type", "button")
                .disabled(busy || offline)
                .on(
                  "click",
                  AppMessage.SubmittedAdmin({
                    action: AdminAction.FetchRemote({ name: remote.name }),
                  }),
                )
                .children("Fetch"),
              h.button
                .class("gp-btn-quiet")
                .attr("type", "button")
                .disabled(busy || offline || branch === null)
                .on(
                  "click",
                  AppMessage.SubmittedAdmin({
                    action: AdminAction.PushRemote({ name: remote.name, branch: branch ?? "" }),
                  }),
                )
                .children("Push"),
              h.button
                .class("gp-btn-quiet")
                .attr("type", "button")
                .disabled(busy || offline || branch === null)
                .on(
                  "click",
                  AppMessage.SubmittedAdmin({
                    action: AdminAction.PullRemote({ name: remote.name, branch: branch ?? "" }),
                  }),
                )
                .children("Pull"),
              h.button
                .class("gp-btn-quiet")
                .attr("type", "button")
                .disabled(busy || offline)
                .on(
                  "click",
                  AppMessage.SubmittedAdmin({
                    action: AdminAction.DeleteRemote({ name: remote.name }),
                  }),
                )
                .children("Delete"),
            ),
          ),
      ),
      h.form
        .class("gp-admin-form")
        .on(
          "submit",
          AppMessage.SubmittedAdmin({
            action: AdminAction.AddRemote({
              name: model.settingsScreen.forms.remoteName,
              url: model.settingsScreen.forms.remoteUrl,
              credential: model.settingsScreen.forms.remoteCredential,
            }),
          }),
        )
        .children(
          text(
            h,
            "remoteName",
            model.settingsScreen.forms.remoteName,
            {
              name: "name",
              required: "",
              autocomplete: "off",
              spellcheck: "false",
              placeholder: "origin",
              "aria-label": "Remote name",
            },
            "gp-input gp-admin-select",
          ),
          text(h, "remoteUrl", model.settingsScreen.forms.remoteUrl, {
            name: "url",
            required: "",
            autocomplete: "off",
            spellcheck: "false",
            placeholder: "https://git.example.com/repo",
            "aria-label": "Remote URL",
          }),
          text(h, "remoteCredential", model.settingsScreen.forms.remoteCredential, {
            name: "credential",
            type: "password",
            autocomplete: "off",
            placeholder: "token (optional)",
            "aria-label": "Credential",
          }),
          h.button
            .class("gp-btn-quiet")
            .attr("type", "submit")
            .disabled(busy || offline)
            .children("Add"),
        ),
      outcome(h, model, "remotes"),
    );
};

const webhooks = (h: H, model: Model, data: SettingsData | null) => {
  const busy = locked(model);
  const offline = data === null || unconfirmed(model);
  return h.section
    .class("gp-setting-card")
    .attr("data-card", "webhooks")
    .children(
      h.h2.class("gp-setting-title").attr("data-with-hint", "").children("Webhooks"),
      h.p
        .class("gp-setting-hint")
        .children(
          "Signed deliveries on repository events. The secret goes in and never comes back out.",
        ),
      rows(h, model, data?.webhooks ?? [], (hook) =>
        h.div
          .class("gp-admin-row")
          .attr("data-wide", "")
          .children(
            h.span.class("gp-admin-url").attr("title", hook.url).children(hook.url),
            h.span.class("gp-field-note").children(hook.created_at.slice(0, 10)),
            h.button
              .class("gp-btn-quiet")
              .attr("type", "button")
              .disabled(busy || offline)
              .on(
                "click",
                AppMessage.SubmittedAdmin({
                  action: AdminAction.DeleteWebhook({ id: hook.id }),
                }),
              )
              .children("Delete"),
          ),
      ),
      h.form
        .class("gp-admin-form")
        .on(
          "submit",
          AppMessage.SubmittedAdmin({
            action: AdminAction.AddWebhook({
              url: model.settingsScreen.forms.webhookUrl,
              secret: model.settingsScreen.forms.webhookSecret,
            }),
          }),
        )
        .children(
          text(h, "webhookUrl", model.settingsScreen.forms.webhookUrl, {
            name: "url",
            required: "",
            autocomplete: "off",
            spellcheck: "false",
            placeholder: "https://ci.example.com/hooks/git-plus",
            "aria-label": "Webhook URL",
          }),
          text(
            h,
            "webhookSecret",
            model.settingsScreen.forms.webhookSecret,
            {
              name: "secret",
              type: "password",
              required: "",
              autocomplete: "off",
              placeholder: "secret",
              "aria-label": "Webhook secret",
            },
            "gp-input gp-admin-select",
          ),
          h.button
            .class("gp-btn-quiet")
            .attr("type", "submit")
            .disabled(busy || offline)
            .children("Add"),
        ),
      outcome(h, model, "webhooks"),
    );
};

const maintenance = (h: H, model: Model, data: SettingsData | null) => {
  const busy = locked(model);
  const offline = data === null || unconfirmed(model);
  const branch = data?.defaultBranch ?? null;
  const reflog = model.settingsScreen.reflog;
  const action = (label: string, next: AdminAction, disabled = false) =>
    h.button
      .class("gp-btn-quiet")
      .attr("type", "button")
      .disabled(busy || offline || disabled)
      .on("click", AppMessage.SubmittedAdmin({ action: next }))
      .children(label);
  return h.section
    .class("gp-setting-card")
    .attr("data-card", "maintenance")
    .children(
      h.h2.class("gp-setting-title").attr("data-with-hint", "").children("Maintenance"),
      h.p
        .class("gp-setting-hint")
        .children(
          "Integrity proves the store still holds real git objects; collection removes what nothing reaches; the reflog remembers every move of a ref.",
        ),
      h.div
        .class("gp-admin-form")
        .children(
          action("Check integrity", AdminAction.Fsck()),
          action("Preview collection", AdminAction.PreviewGc()),
          action("Collect garbage", AdminAction.Gc()),
          action("Show reflog", AdminAction.ShowReflog({ branch: branch ?? "" }), branch === null),
        ),
      reflog !== null &&
        h.div.class("gp-admin-list").children(
          reflog.map((entry) =>
            h.div
              .class("gp-admin-row")
              .attr("data-wide", "")
              .children(
                h.span
                  .class("gp-sha")
                  .children(`${entry.from?.slice(0, 7) ?? "·"} → ${entry.to?.slice(0, 7) ?? "·"}`),
                h.span.class("gp-admin-url").children(entry.message),
                h.span.class("gp-field-note").children(entry.at.slice(0, 10)),
              ),
          ),
        ),
      outcome(h, model, "maintenance"),
    );
};

/**
 * The branch rules the repository actually enforces, and a form that publishes
 * new ones through `policy.write`'s own door. Local toggles are gone: what
 * this card shows is what a push meets.
 */
const policy = (h: H, model: Model, data: SettingsData | null) => {
  const rules = data?.policy ?? null;
  const forms = model.settingsScreen.forms;
  const failure = AsyncData.getError(model.settingsScreen.data);
  // The label is a `<label for>` the button's id, so a click on the text
  // toggles the switch as well.
  const switchRow = (
    field: "policyRequirePullRequest" | "policyRequireResolvedThreads",
    checked: boolean,
    label: string,
  ) => {
    const id = `gp-${field}`;
    return Switch(h, {
      props: { checked, name: field },
      onToggle: ({ checked: value }) => AppMessage.ToggledSettingsField({ field, value }),
      view: (parts) =>
        h.div
          .class("gp-field-label gp-switch-row")
          .children(
            parts
              .root(h.button.id(id).class("gp-switch"))
              .children(parts.thumb(h.span.class("gp-switch-thumb"))),
            h.label.attr("for", id).children(label),
          ),
    });
  };
  return h.section
    .class("gp-setting-card")
    .attr("data-card", "policy")
    .children(
      h.h2.class("gp-setting-title").attr("data-with-hint", "").children("Branch policy"),
      h.p
        .class("gp-setting-hint")
        .children(
          "What the repository enforces on protected branches — read from ",
          h.code.children("refs/meta/policy"),
          ", written back through it. Saving needs ",
          h.code.children("policy.write"),
          ".",
        ),
      rules === null
        ? h.div.class("gp-field-value").children(
            // `null` rather than "Offline" when the read simply came back
            // without a policy: the server answered every other card on
            // this screen, and calling that an outage sends an operator
            // after a network that is fine. `LoadSettings` swallows a
            // refused `GET /policy`, so this is the ordinary shape for a
            // reader without `policy.read`.
            unavailable(
              failure._tag === "Some" ? failure.value : null,
              "the policy could not be read",
            ),
          )
        : h.div.children(
            h.form
              .on(
                "submit",
                AppMessage.SubmittedAdmin({
                  action: AdminAction.WritePolicy({
                    protectedRefs: forms.policyProtected,
                    approvals: forms.policyApprovals,
                    checks: forms.policyChecks,
                    requirePullRequest: forms.policyRequirePullRequest,
                    requireResolvedThreads: forms.policyRequireResolvedThreads,
                  }),
                }),
              )
              .children(
                h.label
                  .class("gp-field-label")
                  .attr("for", "gp-policy-protected")
                  .children("Protected refs"),
                text(h, "policyProtected", forms.policyProtected, {
                  id: "gp-policy-protected",
                  name: "protected",
                  autocomplete: "off",
                  placeholder: "refs/heads/main, refs/tags/*",
                }),
                h.label
                  .class("gp-field-label")
                  .attr("for", "gp-policy-approvals")
                  .children("Required approvals"),
                text(h, "policyApprovals", forms.policyApprovals, {
                  id: "gp-policy-approvals",
                  name: "approvals",
                  type: "number",
                  min: "0",
                }),
                h.label
                  .class("gp-field-label")
                  .attr("for", "gp-policy-checks")
                  .children("Required checks"),
                text(h, "policyChecks", forms.policyChecks, {
                  id: "gp-policy-checks",
                  name: "checks",
                  autocomplete: "off",
                  placeholder: "test, lint",
                }),
                switchRow(
                  "policyRequirePullRequest",
                  forms.policyRequirePullRequest,
                  "Require a pull request on protected branches",
                ),
                switchRow(
                  "policyRequireResolvedThreads",
                  forms.policyRequireResolvedThreads,
                  "Require review threads resolved before merge",
                ),
                h.div.class("gp-dialog-actions").children(
                  h.button
                    .class("gp-btn-quiet")
                    .attr("type", "submit")
                    // Beside `busy` because the card can now be drawn
                    // from an answer the last read failed to confirm,
                    // and publishing from one would write rules the
                    // repository may have moved past.
                    .disabled(locked(model) || unconfirmed(model))
                    .children("Publish policy"),
                ),
              ),
            h.div
              .class("gp-field-value")
              .attr("data-note", "policy")
              .children(
                rules.ref === null
                  ? "Defaults — nothing published yet."
                  : `Published at ${rules.ref.slice(0, 7)}.`,
              ),
          ),
      outcome(h, model, "policy"),
    );
};

const dangerRow = (h: H, title: string, hint: string, label: string) =>
  h.div
    .class("gp-danger-row")
    .children(
      h.div.children(
        h.div.class("gp-danger-row-title").children(title),
        h.div.class("gp-danger-row-hint").children(hint),
      ),
      h.button
        .class("gp-danger-btn")
        .attr("type", "button")
        .disabled(true)
        .attr("title", "No API endpoint yet")
        .children(label),
    );

const danger = (h: H) =>
  h.section
    .class("gp-danger")
    .children(
      h.h2.class("gp-danger-title").children("Danger zone"),
      dangerRow(h, "Archive repository", "Mark read-only and hide from search.", "Archive"),
      dangerRow(h, "Delete repository", "Permanent. There is no undo.", "Delete"),
    );

export const view = (model: Model, h: H) => {
  const held = AsyncData.getData(model.settingsScreen.data);
  const data = held._tag === "Some" ? held.value : null;
  return h.div
    .class("gp-screen")
    .children(
      h.div
        .class("gp-settings")
        .children(
          h.h1.class("gp-heading").children("Settings"),
          general(h, model, data),
          identity(h, model),
          branches(h, model, data),
          tags(h, model, data),
          remotes(h, model, data),
          webhooks(h, model, data),
          maintenance(h, model, data),
          policy(h, model, data),
          danger(h),
        ),
    );
};
