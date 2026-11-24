/**
 * Client mode's demo model: a scripted provider ("faux", model "faux-1") the session loads, so the
 * demo makes no model calls. It streams its replies slowly enough to watch them cross.
 * - A message with "board" gets a call to the board tool (board.ts) with two decisions.
 * - A message with "decide" gets a call to majordomo's decide tool, when the session loads it.
 * - A message with "long" gets a long reply, to join midway or interrupt.
 * - A message with "send" gets a call to send_note, which approve.ts puts to the principal first.
 * - Anything else is echoed back.
 * A tool's result is answered with what the tool returned.
 */

import { fauxAssistantMessage, fauxProvider, fauxText, fauxToolCall } from "@earendil-works/pi-ai";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

type Message = { role: string; content: unknown };

function text(content: unknown): string {
	if (typeof content === "string") return content;
	if (!Array.isArray(content)) return "";
	return content.map((part: { type?: string; text?: string }) => (part.type === "text" ? part.text : "")).join("");
}

const BOARD = {
	title: "Two invitations need your call",
	items: [
		{ question: "Design review, Thursday 10:00", options: ["Accept", "Decline", "Propose Friday"] },
		{ question: "Vendor lunch, Friday 12:30", options: ["Decline", "Accept", "Send a delegate"] },
	],
};

/** majordomo's decide tool's board (kits/decide/pi/decide.ts). */
const DECISIONS = {
	title: "This week's open items",
	items: [
		{
			question: "Design review, Thursday 10:00",
			options: [
				{ label: "Accept" },
				{ label: "Decline" },
				{ label: "Propose Friday", description: "Offer 10:00 Friday" },
			],
			details: "Conflicts with the 1:1 you moved to Thursday.",
		},
		{
			question: "Reply to the vendor's draft",
			options: [{ label: "Send as is" }, { label: "Hold" }],
			recommended: 1,
		},
	],
};

export default function fauxModel(pi: ExtensionAPI): void {
	const provider = fauxProvider({ provider: "faux", tokensPerSecond: 60 });
	const reply = (context: { messages: Message[] }) => {
		const last = context.messages.filter((m) => m.role !== "system").at(-1);
		if (last?.role === "toolResult")
			return fauxAssistantMessage([fauxText(`Done. The tool said: ${text(last.content)}`)]);
		const said = text(last?.content).trim();
		if (/board/i.test(said)) {
			return fauxAssistantMessage(
				[fauxText("Two invitations need your call; I've put them on a board."), fauxToolCall("board", BOARD)],
				{
					stopReason: "toolUse",
				},
			);
		}
		if (/decide/i.test(said)) {
			return fauxAssistantMessage(
				[
					fauxText("A few things for you to decide."),
					fauxToolCall("decide", DECISIONS as unknown as Parameters<typeof fauxToolCall>[1]),
				],
				{
					stopReason: "toolUse",
				},
			);
		}
		if (/long/i.test(said)) {
			const paragraph =
				"The session streams this long reply a few tokens at a time, so a client can join it midway or interrupt it with Escape.";
			return fauxAssistantMessage([
				fauxText(Array.from({ length: 12 }, (_, i) => `${i + 1}. ${paragraph}`).join("\n\n")),
			]);
		}
		if (/send/i.test(said)) {
			return fauxAssistantMessage(
				[fauxText("I'll send the note once you allow it."), fauxToolCall("send_note", { to: "team", text: said })],
				{
					stopReason: "toolUse",
				},
			);
		}
		return fauxAssistantMessage([
			fauxText(
				`You said "${said}". This reply was written by a session in another process and streamed to this terminal over RPC.`,
			),
		]);
	};
	provider.setResponses(Array.from({ length: 500 }, () => reply));
	pi.registerProvider(provider.provider);
}
