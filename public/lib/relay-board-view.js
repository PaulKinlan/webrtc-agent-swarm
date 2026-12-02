/**
 * RelayDesk 3-lane board renderer shared by the lab workbench (/) and the
 * RelayDesk app (/app). Builds DOM with createElement/textContent only.
 */
import {
  RELAY_LANES,
  cardActions,
  groupTasksByLane,
  ownerLabel,
  peerShortLabel,
} from "./relay-desk.js";

/**
 * @typedef {"claim" | "note" | "complete" | "remove"} RelayCardAction
 */

/**
 * @typedef {Object} RelayBoardViewOptions
 * @property {string} localPeerId
 * @property {(action: RelayCardAction, task: import("./crdt-log.d.ts").CrdtTaskView, noteText?: string) => void} onAction
 * @property {string | null} [openNoteTaskId]
 * @property {(taskId: string | null) => void} [onToggleNote]
 * @property {Map<string, string>} [noteDrafts]
 * @property {boolean} [showMeta]
 * @property {string} [removeLabel]
 * @property {Set<string>} [flashTaskIds]
 */

/**
 * @param {Document} doc
 * @param {string} tag
 * @param {string} [className]
 * @param {string} [text]
 * @returns {HTMLElement}
 */
function make(doc, tag, className, text) {
  const node = doc.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

/**
 * Append children one by one (appendChild keeps DOM and Workers typings apart).
 * @param {Node} parent
 * @param {...Node} children
 */
function add(parent, ...children) {
  for (const child of children) parent.appendChild(child);
}

/**
 * @param {Document} doc
 * @param {string} label
 * @param {string} className
 * @param {string} focusKey
 * @param {string} ariaLabel
 * @param {boolean} enabled
 * @param {() => void} onClick
 */
function makeButton(doc, label, className, focusKey, ariaLabel, enabled, onClick) {
  const btn = /** @type {HTMLButtonElement} */ (make(doc, "button", className, label));
  btn.type = "button";
  btn.dataset.focusKey = focusKey;
  btn.setAttribute("aria-label", ariaLabel);
  btn.disabled = !enabled;
  btn.addEventListener("click", onClick);
  return btn;
}

/**
 * Render (or re-render) the board into `root`, preserving keyboard focus and
 * any note text being typed across re-renders triggered by remote ops.
 * @param {HTMLElement} root
 * @param {import("./crdt-log.d.ts").CrdtState} state
 * @param {RelayBoardViewOptions} options
 * @returns {import("./relay-desk.d.ts").RelayBoard}
 */
export function renderRelayBoard(root, state, options) {
  const doc = root.ownerDocument;
  const board = groupTasksByLane(state);
  const drafts = options.noteDrafts || new Map();
  const removeLabel = options.removeLabel || "Delete";

  const active = doc.activeElement;
  const focusKey =
    active instanceof HTMLElement && root.contains(active) ? active.dataset.focusKey || "" : "";
  let caret = -1;
  if (active instanceof HTMLInputElement && root.contains(active)) {
    caret = active.selectionStart ?? active.value.length;
  }

  const lanesWrap = make(doc, "div", "relay-lanes");
  for (const lane of RELAY_LANES) {
    const tasks = board[lane.id];
    const section = make(doc, "section", `relay-lane lane-${lane.id}`);
    section.dataset.lane = lane.id;
    const headingId = `${root.id || "relay"}-lane-${lane.id}`;
    section.setAttribute("aria-labelledby", headingId);

    const head = make(doc, "header", "relay-lane-head");
    const h = make(doc, "h3", "relay-lane-title", lane.title);
    h.id = headingId;
    const count = make(doc, "span", "relay-lane-count", String(tasks.length));
    count.setAttribute("aria-label", `${tasks.length} task${tasks.length === 1 ? "" : "s"}`);
    add(head, h, count);

    const list = make(doc, "ol", "relay-cards");
    if (tasks.length === 0) {
      add(list, make(doc, "li", "relay-empty", lane.empty));
    }

    for (const task of tasks) {
      const actions = cardActions(task, options.localPeerId);
      const card = make(doc, "li", "relay-card");
      card.dataset.taskId = task.taskId;
      card.dataset.lane = lane.id;
      if (options.flashTaskIds && options.flashTaskIds.has(task.taskId)) {
        card.classList.add("is-flash");
      }

      const top = make(doc, "div", "relay-card-top");
      add(top,
        make(doc, "span", "relay-card-title", task.title),
        make(doc, "span", `relay-role role-${task.role}`, task.role)
      );

      const owner = make(doc, "p", "relay-owner", ownerLabel(task));
      if (task.assignee && task.assignee === options.localPeerId) {
        owner.classList.add("is-mine");
      }

      add(card, top, owner);

      if (task.notes.length > 0) {
        const notes = make(doc, "ul", "relay-notes");
        notes.setAttribute("aria-label", "Field notes");
        for (const note of task.notes.slice(-3)) {
          const item = make(doc, "li", "relay-note");
          add(item, make(doc, "span", "relay-note-author", `${peerShortLabel(note.peerId)}:`), doc.createTextNode(` ${note.text}`));
          add(notes, item);
        }
        add(card, notes);
      }

      if (options.showMeta) {
        add(card,
          make(doc, "p", "relay-meta", `@L${task.lamport} · last edit ${peerShortLabel(task.updatedBy)} · ${task.taskId}`)
        );
      }

      const row = make(doc, "div", "relay-card-actions");
      add(row,
        makeButton(doc, "Claim", "btn btn-compact btn-claim", `${task.taskId}:claim`, `Claim: ${task.title}`, actions.claim, () =>
          options.onAction("claim", task)
        ),
        makeButton(doc, "+ Note", "btn btn-compact btn-note", `${task.taskId}:note`, `Add note: ${task.title}`, actions.note, () => {
          if (options.onToggleNote) {
            options.onToggleNote(options.openNoteTaskId === task.taskId ? null : task.taskId);
          }
        }),
        makeButton(doc, "Complete", "btn btn-compact btn-complete", `${task.taskId}:complete`, `Complete: ${task.title}`, actions.complete, () =>
          options.onAction("complete", task)
        ),
        makeButton(doc, removeLabel, "btn btn-compact btn-remove", `${task.taskId}:remove`, `${removeLabel}: ${task.title}`, actions.remove, () =>
          options.onAction("remove", task)
        )
      );
      add(card, row);

      if (options.openNoteTaskId === task.taskId) {
        const form = /** @type {HTMLFormElement} */ (make(doc, "form", "relay-note-form"));
        const inputId = `${root.id || "relay"}-note-${task.taskId}`;
        const label = /** @type {HTMLLabelElement} */ (make(doc, "label", "sr-only", `Field note for ${task.title}`));
        label.htmlFor = inputId;
        const input = /** @type {HTMLInputElement} */ (make(doc, "input", "relay-note-input"));
        input.type = "text";
        input.id = inputId;
        input.maxLength = 120;
        input.required = true;
        input.autocomplete = "off";
        input.placeholder = "Finding, e.g. 502s isolated to fra-03";
        input.value = drafts.get(task.taskId) || "";
        input.dataset.focusKey = `${task.taskId}:note-input`;
        input.addEventListener("input", () => {
          drafts.set(task.taskId, input.value);
        });
        const save = /** @type {HTMLButtonElement} */ (make(doc, "button", "btn btn-compact btn-primary", "Save note"));
        save.type = "submit";
        save.dataset.focusKey = `${task.taskId}:note-save`;
        const cancel = /** @type {HTMLButtonElement} */ (make(doc, "button", "btn btn-compact", "Cancel"));
        cancel.type = "button";
        cancel.addEventListener("click", () => {
          drafts.delete(task.taskId);
          if (options.onToggleNote) options.onToggleNote(null);
        });
        form.addEventListener("submit", (event) => {
          event.preventDefault();
          const text = input.value.trim();
          if (!text) return;
          drafts.delete(task.taskId);
          options.onAction("note", task, text);
        });
        add(form, label, input, save, cancel);
        add(card, form);
      }

      add(list, card);
    }

    add(section, head, list);
    add(lanesWrap, section);
  }

  root.replaceChildren(lanesWrap);

  const openInput =
    options.openNoteTaskId !== null && options.openNoteTaskId !== undefined
      ? root.querySelector(`[data-focus-key="${CSS.escape(options.openNoteTaskId)}:note-input"]`)
      : null;
  const fallbackKey = focusKey.includes(":note-") ? focusKey.replace(/:note-(input|save)$/, ":note") : "";
  const restoreTarget = focusKey
    ? root.querySelector(`[data-focus-key="${CSS.escape(focusKey)}"]`) ||
      (fallbackKey ? root.querySelector(`[data-focus-key="${CSS.escape(fallbackKey)}"]`) : null)
    : null;
  if (focusKey.endsWith(":note") && openInput instanceof HTMLInputElement) {
    openInput.focus({ preventScroll: true });
  } else if (
    restoreTarget instanceof HTMLElement &&
    !(restoreTarget instanceof HTMLButtonElement && restoreTarget.disabled)
  ) {
    restoreTarget.focus({ preventScroll: true });
    if (restoreTarget instanceof HTMLInputElement && caret >= 0) {
      restoreTarget.setSelectionRange(caret, caret);
    }
  }

  return board;
}
