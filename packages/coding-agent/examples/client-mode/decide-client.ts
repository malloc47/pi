/**
 * Client mode's demo with majordomo's own decision board: the client half that majordomo's decide
 * tool (kits/decide/pi/decide.ts, loaded in the session) would need. Over RPC that tool already asks
 * for its board as an input dialog titled `maj-decide:` plus the board, and parses a reply such as
 * "1a, 2b - not this week". This half draws that dialog with majordomo's BoardView, the component
 * the tool draws in pi's own TUI, and answers in the tool's reply format.
 *
 * It loads majordomo's plain modules from $MAJORDOMO (default ~/src/majordomo). The component below
 * is the one inside decide.ts's execute(), copied; in majordomo, the tool would export it and this
 * half would be a dozen lines beside it.
 */

import { homedir } from "node:os";
import { join } from "node:path";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { Editor, type EditorTheme, Key, matchesKey, wrapTextWithAnsi } from "@earendil-works/pi-tui";

const DECIDE = "maj-decide:";
const LETTERS = "abcdefghi";

type Option = { label: string };
type Board = { title?: string; items: Array<{ question: string; options: Option[] }> };
type Outcome = { answers: Array<{ item: number; choice?: string; note?: string }>; cancelled: boolean };
type ViewKey = "up" | "down" | "left" | "right" | "enter" | "escape" | "tab" | { char: string };
type Effect = undefined | { editNote: number } | { done: Outcome };
interface View {
	decisions: { notes: (string | undefined)[] };
	render(width: number, theme: unknown, wrap: typeof wrapTextWithAnsi, editor?: string[]): string[];
	handle(key: ViewKey): Effect;
	setNote(item: number, note: string): void;
}

function decode(data: string): ViewKey | undefined {
	if (matchesKey(data, Key.up)) return "up";
	if (matchesKey(data, Key.down)) return "down";
	if (matchesKey(data, Key.left)) return "left";
	if (matchesKey(data, Key.right)) return "right";
	if (matchesKey(data, Key.enter)) return "enter";
	if (matchesKey(data, Key.escape)) return "escape";
	if (matchesKey(data, Key.tab)) return "tab";
	return data.length === 1 ? { char: data.toLowerCase() } : undefined;
}

/** The outcome as the reply decide's parseReply reads: "1a - note, 2c". */
function replyOf(board: Board, outcome: Outcome): string {
	return outcome.answers
		.filter((answer) => answer.choice !== undefined)
		.map((answer) => {
			const option = board.items[answer.item - 1].options.findIndex((o) => o.label === answer.choice);
			return `${answer.item}${LETTERS[option]}${answer.note ? ` - ${answer.note}` : ""}`;
		})
		.join(", ");
}

export default async function decideClient(pi: ExtensionAPI): Promise<void> {
	const root = process.env.MAJORDOMO ?? join(homedir(), "src", "majordomo");
	const { BoardView } = (await import(join(root, "plugin", "decide", "view.ts"))) as {
		BoardView: new (board: Board) => View;
	};

	pi.on("remote_ui_request", async (event, ctx) => {
		if (event.method !== "input" || !event.title.startsWith(DECIDE)) return undefined;
		const board = JSON.parse(event.title.slice(DECIDE.length)) as Board;
		const outcome = await ctx.ui.custom<Outcome | undefined>((tui, theme, _keybindings, done) => {
			event.signal.addEventListener("abort", () => done(undefined), { once: true });
			const view = new BoardView(board);
			const editorTheme: EditorTheme = {
				borderColor: (s) => theme.fg("accent", s),
				selectList: {
					selectedPrefix: (t) => theme.fg("accent", t),
					selectedText: (t) => theme.fg("accent", t),
					description: (t) => theme.fg("muted", t),
					scrollInfo: (t) => theme.fg("dim", t),
					noMatch: (t) => theme.fg("warning", t),
				},
			};
			const editor = new Editor(tui, editorTheme);
			let editing: number | undefined;
			let cached: string[] | undefined;
			const refresh = () => {
				cached = undefined;
				tui.requestRender();
			};
			editor.onSubmit = (value) => {
				if (editing !== undefined) view.setNote(editing, value);
				editing = undefined;
				editor.setText("");
				refresh();
			};
			return {
				render(width: number) {
					cached ??= view.render(
						width,
						theme,
						wrapTextWithAnsi,
						editing === undefined ? undefined : editor.render(Math.max(1, width - 4)),
					);
					return cached;
				},
				invalidate() {
					cached = undefined;
				},
				handleInput(data: string) {
					if (editing !== undefined) {
						if (matchesKey(data, Key.escape)) {
							editing = undefined;
							editor.setText("");
						} else {
							editor.handleInput(data);
						}
						refresh();
						return;
					}
					const key = decode(data);
					if (key === undefined) return;
					const effect = view.handle(key);
					if (effect && "done" in effect) {
						done(effect.done);
						return;
					}
					if (effect && "editNote" in effect) {
						editing = effect.editNote;
						editor.setText(view.decisions.notes[effect.editNote] ?? "");
					}
					refresh();
				},
			};
		});
		// A board closed early still sends what was decided.
		const reply = outcome && replyOf(board, outcome);
		return reply ? { value: reply } : { cancelled: true };
	});
}
