/**
 * Client mode's demo of one extension in two halves: a decision board.
 *
 * The same file loads in the session and in the client, and each half does its own part:
 * - The session's half is the `board` tool. In pi's own TUI it draws the board itself. Over RPC it
 *   asks for the board as an input dialog titled `board:` plus the board, waits for the answer
 *   ("1a, 2c"), and records what was decided as a `board-decided` entry.
 * - The client's half draws that dialog as the board component (remote_ui_request), from the
 *   session's state the dialog carries, and sends back the principal's answer, which reaches the
 *   tool call waiting in the session. It closes the board if the session stops waiting.
 * - Both halves keep a widget of what's been decided, drawn from the session's entries, which the
 *   client mirrors.
 */

import type { ExtensionAPI, ExtensionContext, Theme } from "@earendil-works/pi-coding-agent";
import { Key, matchesKey, Text, type TUI, truncateToWidth } from "@earendil-works/pi-tui";
import { Type } from "typebox";

interface Board {
	title?: string;
	items: Array<{ question: string; options: string[] }>;
}

const PREFIX = "board:";
const LETTERS = "abcdefghi";

const BoardSchema = Type.Object({
	title: Type.Optional(Type.String()),
	items: Type.Array(Type.Object({ question: Type.String(), options: Type.Array(Type.String()) })),
});

/** The board as a component: up and down pick an item, left and right its option, enter decides. */
function boardComponent(board: Board, signal?: AbortSignal) {
	return (tui: TUI, theme: Theme, _keybindings: unknown, done: (choices: number[] | undefined) => void) => {
		const choices = board.items.map(() => 0);
		let row = 0;
		signal?.addEventListener("abort", () => done(undefined), { once: true });
		return {
			render(width: number): string[] {
				const lines = [
					theme.fg("accent", "─".repeat(width)),
					` ${theme.fg("accent", theme.bold(board.title ?? "Decide"))}`,
					"",
				];
				board.items.forEach((item, i) => {
					const mark = i === row ? theme.fg("accent", "› ") : "  ";
					lines.push(truncateToWidth(` ${mark}${i + 1}. ${item.question}`, width));
					const options = item.options.map((option, j) =>
						j === choices[i] ? theme.bg("selectedBg", theme.fg("accent", ` ${option} `)) : ` ${option} `,
					);
					lines.push(truncateToWidth(`      ${options.join(" ")}`, width));
				});
				lines.push("", theme.fg("dim", " ↑↓ item · ←→ choice · enter decide · esc close"));
				return lines;
			},
			invalidate() {},
			handleInput(data: string) {
				if (matchesKey(data, Key.up)) row = Math.max(0, row - 1);
				else if (matchesKey(data, Key.down)) row = Math.min(board.items.length - 1, row + 1);
				else if (matchesKey(data, Key.left)) choices[row] = Math.max(0, choices[row] - 1);
				else if (matchesKey(data, Key.right))
					choices[row] = Math.min(board.items[row].options.length - 1, choices[row] + 1);
				else if (matchesKey(data, Key.enter)) return done(choices);
				else if (matchesKey(data, Key.escape)) return done(undefined);
				tui.requestRender();
			},
		};
	};
}

const replyOf = (choices: number[]) => choices.map((choice, i) => `${i + 1}${LETTERS[choice]}`).join(", ");

function parseReply(board: Board, reply: string): string[] {
	const answers = board.items.map(() => "undecided");
	for (const part of reply.split(",")) {
		const match = /^\s*(\d+)\s*([a-i])\s*$/i.exec(part);
		const item = match && board.items[Number(match[1]) - 1];
		const option = match && item?.options[LETTERS.indexOf(match[2].toLowerCase())];
		if (option) answers[Number(match[1]) - 1] = option;
	}
	return answers;
}

/** What's been decided, from the session's entries: here they're the session's own, in a client the mirror's. */
function showDecided(ctx: ExtensionContext): void {
	// A session over RPC leaves the drawing to its client.
	if (ctx.mode === "rpc") return;
	const decided = ctx.sessionManager
		.getEntries()
		.filter((entry) => entry.type === "custom" && entry.customType === "board-decided")
		.map((entry) => (entry as { data?: { answers?: string[] } }).data?.answers ?? []);
	const last = decided.at(-1);
	ctx.ui.setWidget("board", last ? [`Boards decided: ${decided.length} · last: ${last.join(", ")}`] : undefined);
}

export default function board(pi: ExtensionAPI): void {
	// The session's half: the tool.
	pi.registerTool({
		name: "board",
		label: "Board",
		description: "Put several decisions to the principal at once, each with its options.",
		parameters: BoardSchema,
		async execute(_id, params, signal, _onUpdate, ctx) {
			const board = params as Board;
			let answers: string[] | undefined;
			if (ctx.mode === "tui") {
				const choices = await ctx.ui.custom<number[] | undefined>(boardComponent(board, signal));
				answers = choices && parseReply(board, replyOf(choices));
			} else if (ctx.mode === "rpc") {
				// Whoever holds the session's RPC draws it: a client's half of this extension, or any
				// RPC host as a plain input dialog.
				const reply = await ctx.ui.input(`${PREFIX}${JSON.stringify(board)}`, "1a, 2b", { signal });
				answers = reply ? parseReply(board, reply) : undefined;
			}
			if (!answers)
				return { content: [{ type: "text", text: "The principal closed the board." }], details: { answers: [] } };
			pi.appendEntry("board-decided", { title: board.title, answers });
			const text = board.items.map((item, i) => `${i + 1}. ${item.question}: ${answers[i]}`).join("\n");
			return { content: [{ type: "text", text }], details: { answers } };
		},
		renderCall(args, theme) {
			const b = args as Board;
			return new Text(
				`${theme.fg("toolTitle", theme.bold("board "))}${theme.fg("muted", `${b.title ?? ""} (${b.items?.length ?? 0} items)`)}`,
				0,
				0,
			);
		},
	});

	// The client's half: the session's board dialog, drawn as the component.
	pi.on("remote_ui_request", async (event, ctx) => {
		if (event.method !== "input" || !event.title.startsWith(PREFIX)) return undefined;
		const board = JSON.parse(event.title.slice(PREFIX.length)) as Board;
		const choices = await ctx.ui.custom<number[] | undefined>(boardComponent(board, event.signal));
		return choices ? { value: replyOf(choices) } : { cancelled: true };
	});

	// Both halves: the widget, from the session's entries.
	pi.on("session_start", (_event, ctx) => showDecided(ctx));
	pi.on("agent_settled", (_event, ctx) => showDecided(ctx));
}
