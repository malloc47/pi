/**
 * Client mode's demo of an approval, the session's alone: a send_note tool and a tool_call gate
 * that asks the principal before it runs, as a guard would. The question is a select dialog, which
 * crosses RPC as it is and which the client draws as pi's own dialog. No client half is needed.
 */

import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";

export default function approve(pi: ExtensionAPI): void {
	pi.registerTool({
		name: "send_note",
		label: "Send note",
		description: "Send a note to someone.",
		parameters: Type.Object({ to: Type.String(), text: Type.String() }),
		async execute(_id, params) {
			return { content: [{ type: "text", text: `Sent to ${params.to}.` }], details: {} };
		},
	});

	pi.on("tool_call", async (event, ctx) => {
		if (event.toolName !== "send_note") return undefined;
		const answer = await ctx.ui.select(`Allow send_note to ${JSON.stringify(event.input)}?`, ["Allow", "Deny"], {
			signal: ctx.signal,
		});
		return answer === "Allow" ? undefined : { block: true, reason: "The principal denied it." };
	});
}
