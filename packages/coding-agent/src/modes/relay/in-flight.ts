// What a session streams only once, kept so that a client joining mid-run can draw it.

import type { RpcRecord } from "./session-port.ts";

/**
 * What an RPC session streams only once: whether a run is going, each running tool's start and
 * latest partial result, the assistant message being streamed, and the latest status, widget, and
 * title. A client that joins mid-run gets the session's entries from `get_entries`, which hold only
 * finished messages. `replay()` covers everything else.
 */
export class InFlight {
	private running = false;
	private streaming: { message: unknown; updates: RpcRecord[] } | undefined;
	private readonly tools = new Map<string, { start: RpcRecord; update?: RpcRecord }>();
	private readonly ui = new Map<string, RpcRecord>();

	/** Takes one record the session wrote, in the order it wrote them. */
	take(record: RpcRecord): void {
		switch (record.type) {
			case "agent_start":
				this.running = true;
				this.tools.clear();
				return;
			case "agent_end":
			case "agent_settled":
				this.running = false;
				this.streaming = undefined;
				this.tools.clear();
				return;
			case "message_start":
				if (role(record) === "assistant") this.streaming = { message: record.message, updates: [] };
				return;
			case "message_update":
				if (this.streaming) keepUpdate(this.streaming.updates, record);
				return;
			case "message_end":
				if (role(record) === "assistant") this.streaming = undefined;
				return;
			case "tool_execution_start":
				if (typeof record.toolCallId === "string") this.tools.set(record.toolCallId, { start: record });
				return;
			case "tool_execution_update": {
				const tool = typeof record.toolCallId === "string" ? this.tools.get(record.toolCallId) : undefined;
				if (tool) tool.update = record;
				return;
			}
			case "tool_execution_end":
				if (typeof record.toolCallId === "string") this.tools.delete(record.toolCallId);
				return;
			case "extension_ui_request":
				this.takeUi(record);
				return;
		}
	}

	/**
	 * The records that redraw what's in flight, in order, for a client that has just drawn the
	 * session's entries: the run's start, each running tool's start and latest update, the streamed
	 * message's start and its updates so far, then the latest statuses, widgets, and title.
	 */
	replay(): RpcRecord[] {
		const records: RpcRecord[] = [];
		if (this.running) records.push({ type: "agent_start" }, { type: "turn_start" });
		for (const tool of this.tools.values()) {
			records.push(tool.start);
			if (tool.update) records.push(tool.update);
		}
		if (this.streaming)
			records.push({ type: "message_start", message: this.streaming.message }, ...this.streaming.updates);
		records.push(...this.ui.values());
		return records;
	}

	private takeUi(record: RpcRecord): void {
		switch (record.method) {
			case "setStatus": {
				const key = `status:${String(record.statusKey)}`;
				if (record.statusText === undefined) this.ui.delete(key);
				else this.ui.set(key, record);
				return;
			}
			case "setWidget": {
				const key = `widget:${String(record.widgetKey)}`;
				if (record.widgetLines === undefined) this.ui.delete(key);
				else this.ui.set(key, record);
				return;
			}
			case "setTitle":
				this.ui.set("title", record);
				return;
		}
	}
}

function role(record: RpcRecord): unknown {
	const message = record.message;
	return typeof message === "object" && message !== null ? (message as { role?: unknown }).role : undefined;
}

/** The deltas whose text the kept copy of a streamed message joins. RPC sends each delta on its own, not the message so far. */
const DELTAS = new Set(["text_delta", "thinking_delta", "toolcall_delta"]);

/**
 * Keeps a message_update for a late client. When it and the update before it are both deltas of one
 * block, it is joined to that update, so what's kept grows with the message's blocks rather than its
 * tokens. The joined record is the later one, carrying its usage, with both deltas' text in order.
 */
function keepUpdate(updates: RpcRecord[], record: RpcRecord): void {
	const event = record.assistantMessageEvent as RpcRecord | undefined;
	const last = updates.at(-1);
	const before = last?.assistantMessageEvent as RpcRecord | undefined;
	if (
		before &&
		event &&
		typeof event.type === "string" &&
		DELTAS.has(event.type) &&
		before.type === event.type &&
		before.contentIndex === event.contentIndex &&
		typeof before.delta === "string" &&
		typeof event.delta === "string"
	) {
		updates[updates.length - 1] = {
			...record,
			assistantMessageEvent: { ...event, delta: before.delta + event.delta },
		};
	} else {
		updates.push(record);
	}
}
