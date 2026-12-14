// The session relay (src/modes/relay/), on a scripted session and clients on in-memory streams.

import { type Duplex, duplexPair } from "node:stream";
import { describe, expect, test } from "vitest";
import { InFlight } from "../src/modes/relay/in-flight.ts";
import type { RpcRecord, SessionListener, SessionPort } from "../src/modes/relay/session-port.ts";
import { type RelayClient, SessionRelay } from "../src/modes/relay/session-relay.ts";

type Rec = Record<string, any>;

/** A scripted session: what the relay wrote to it, and a way to write as the session does. */
class ScriptedSession implements SessionPort {
	readonly received: Rec[] = [];
	private readonly listeners = new Set<SessionListener>();
	failing: string | undefined;

	listen(listener: SessionListener): () => void {
		this.listeners.add(listener);
		return () => void this.listeners.delete(listener);
	}

	write(record: RpcRecord): void {
		if (this.failing) throw new Error(this.failing);
		this.received.push(record);
	}

	emit(record: Rec): void {
		for (const listener of this.listeners) listener.record(record);
	}

	end(reason: string): void {
		for (const listener of [...this.listeners]) listener.end(reason);
	}

	/** The last record of `type` the relay wrote, once it has. */
	async next(type: string): Promise<Rec> {
		await until(() => this.received.some((record) => record.type === type));
		const found = this.received.filter((record) => record.type === type).at(-1)!;
		return found;
	}

	/** Answers the last record of `type` the relay wrote. */
	async answer(type: string, data: unknown = {}): Promise<Rec> {
		const record = await this.next(type);
		this.emit({ type: "response", id: record.id, command: type, success: true, data });
		return record;
	}
}

/** A client on one end of an in-memory stream: what it was sent, and a way to send records. */
class TestClient {
	readonly got: Rec[] = [];
	readonly end: Duplex;
	readonly relayed: RelayClient;

	constructor(relay: SessionRelay, options?: { buffered?: string }) {
		const [ours, theirs] = duplexPair();
		this.end = ours;
		this.relayed = relay.attach(theirs, options);
		let buffer = "";
		ours.setEncoding("utf8");
		ours.on("data", (chunk: string) => {
			buffer += chunk;
			for (let i = buffer.indexOf("\n"); i >= 0; i = buffer.indexOf("\n")) {
				this.got.push(JSON.parse(buffer.slice(0, i)));
				buffer = buffer.slice(i + 1);
			}
		});
	}

	send(record: Rec): void {
		this.end.write(`${JSON.stringify(record)}\n`);
	}

	async next(match: (record: Rec) => boolean): Promise<Rec> {
		await until(() => this.got.some(match));
		return this.got.find(match)!;
	}

	/** Takes its snapshot: a whole get_entries, answered by the session. */
	async snapshot(session: ScriptedSession, id = "snap"): Promise<void> {
		this.send({ type: "get_entries", id });
		await until(() => session.received.some((record) => record.type === "get_entries" && !record.answered));
		const asked = session.received.find((record) => record.type === "get_entries" && !record.answered)!;
		asked.answered = true;
		session.emit({ type: "response", id: asked.id, command: "get_entries", success: true, data: { entries: [] } });
		await this.next((record) => record.type === "response" && record.id === id);
	}
}

async function until(check: () => boolean, ms = 2000): Promise<void> {
	const end = Date.now() + ms;
	while (!check()) {
		if (Date.now() > end) throw new Error("timed out");
		await new Promise((done) => setTimeout(done, 5));
	}
}

const settle = () => new Promise((done) => setTimeout(done, 20));

const dialog = (id: string): Rec => ({
	type: "extension_ui_request",
	id,
	method: "select",
	title: "Allow it?",
	options: ["Allow", "Deny"],
});

describe("the relay's routing", () => {
	test("a client's record reaches the session under the relay's id, and its response reaches that client alone, under its own", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay();
		relay.use(session);
		const a = new TestClient(relay);
		const b = new TestClient(relay);
		a.send({ type: "get_state", id: 7 });
		const written = await session.answer("get_state", { sessionId: "s1" });
		expect(written.id).toMatch(/^relay-\d+$/);
		const response = await a.next((record) => record.type === "response");
		expect(response).toEqual({
			type: "response",
			id: 7,
			command: "get_state",
			success: true,
			data: { sessionId: "s1" },
		});
		await settle();
		expect(b.got).toEqual([]);
		// A response to an id that isn't the relay's answers the host's own record: no client hears it.
		session.emit({ type: "response", id: "host-1", command: "prompt", success: true });
		await settle();
		expect([...a.got, ...b.got].filter((record) => record.id === "host-1")).toEqual([]);
	});

	test("the session's events reach every client", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay();
		relay.use(session);
		const a = new TestClient(relay);
		const b = new TestClient(relay);
		session.emit({ type: "agent_start" });
		await a.next((record) => record.type === "agent_start");
		await b.next((record) => record.type === "agent_start");
	});

	test("a record without an id, a line that isn't JSON, and a record past the limit are each told, and only the last disconnects", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay({ name: "the test relay", maxRecordBytes: 1024 });
		relay.use(session);
		const c = new TestClient(relay);
		c.send({ type: "get_state" });
		await c.next((record) => record.message === "the test relay answers records that carry an id");
		c.end.write("not json\n");
		await c.next((record) => record.message === "the test relay reads one JSON record per line");
		c.send({ type: "prompt", id: "big", message: "x".repeat(2048) });
		await c.next((record) => record.message === "the test relay reads records of at most 1024 bytes");
		await until(() => c.relayed.closed);
		expect(session.received).toEqual([]);
	});

	test("what the host read past its own handshake is read as the client's", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay();
		relay.use(session);
		const c = new TestClient(relay, { buffered: `${JSON.stringify({ type: "get_state", id: "early" })}\n` });
		await session.answer("get_state");
		await c.next((record) => record.id === "early");
	});

	test("a client that doesn't read is disconnected, past the limit, rather than buffered for", async () => {
		const session = new ScriptedSession();
		const logs: string[] = [];
		const relay = new SessionRelay({ maxUnreadBytes: 4096, log: (line) => logs.push(line) });
		relay.use(session);
		const [, theirs] = duplexPair();
		const client = relay.attach(theirs);
		for (let i = 0; i < 100 && !client.closed; i++) session.emit({ type: "message_update", text: "x".repeat(512) });
		await until(() => client.closed);
		expect(logs).toContain("client 1 wasn't reading, so its connection was closed");
	});
});

describe("the relay's catch-up", () => {
	test("a client's first whole get_entries is followed by what's in flight, then the live records; a client that never takes one gets no replay", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay();
		relay.use(session);
		const first = new TestClient(relay);
		session.emit({ type: "agent_start" });
		session.emit({ type: "turn_start" });
		session.emit({ type: "tool_execution_start", toolCallId: "t1", toolName: "bash" });
		session.emit({ type: "tool_execution_update", toolCallId: "t1", partialResult: "1" });
		session.emit({ type: "tool_execution_update", toolCallId: "t1", partialResult: "1 2" });
		session.emit({ type: "message_start", message: { role: "assistant", content: [] } });
		session.emit({ type: "message_update", assistantMessageEvent: { type: "text_start", contentIndex: 0 } });
		session.emit({
			type: "message_update",
			assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "Hel" },
		});
		session.emit({
			type: "message_update",
			assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "lo" },
		});
		session.emit({ type: "extension_ui_request", id: "u1", method: "setStatus", statusKey: "k", statusText: "busy" });
		session.emit({ type: "extension_ui_request", id: "u2", method: "setTitle", title: "work" });
		const late = new TestClient(relay);
		await late.snapshot(session);
		session.emit({
			type: "message_update",
			assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "!" },
		});
		await late.next((record) => record.assistantMessageEvent?.delta === "!");
		const after = late.got.slice(late.got.findIndex((record) => record.id === "snap"));
		expect(
			after.map((record) =>
				record.type === "message_update"
					? `${record.assistantMessageEvent.type}:${record.assistantMessageEvent.delta ?? ""}`
					: record.type === "tool_execution_update"
						? `update:${record.partialResult}`
						: record.type === "extension_ui_request"
							? record.method
							: record.type,
			),
		).toEqual([
			"response",
			"agent_start",
			"turn_start",
			"tool_execution_start",
			"update:1 2",
			"message_start",
			"text_start:",
			"text_delta:Hello",
			"setStatus",
			"setTitle",
			"text_delta:!",
		]);
		expect(late.relayed.caughtUp).toBe(true);
		expect(first.relayed.caughtUp).toBe(false);
		expect(first.got.filter((record) => record.type === "agent_start")).toHaveLength(1);
	});

	test("what's in flight forgets a run once it has ended, and a status or widget once cleared", () => {
		const flight = new InFlight();
		flight.take({ type: "agent_start" });
		flight.take({ type: "message_start", message: { role: "assistant" } });
		flight.take({ type: "extension_ui_request", method: "setWidget", widgetKey: "w", widgetLines: ["a"] });
		flight.take({ type: "extension_ui_request", method: "setStatus", statusKey: "s", statusText: "on" });
		flight.take({ type: "extension_ui_request", method: "setStatus", statusKey: "s" });
		flight.take({ type: "agent_end" });
		expect(flight.replay()).toEqual([
			{ type: "extension_ui_request", method: "setWidget", widgetKey: "w", widgetLines: ["a"] },
		]);
	});
});

describe("the session's dialogs", () => {
	test("reach every client that has caught up, a late one included; the first answer settles one, and the others are told", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay();
		relay.use(session);
		const a = new TestClient(relay);
		await a.snapshot(session, "a-snap");
		session.emit(dialog("d1"));
		await a.next((record) => record.id === "d1" && record.method === "select");
		const b = new TestClient(relay);
		const early = new TestClient(relay);
		await b.snapshot(session, "b-snap");
		await b.next((record) => record.id === "d1" && record.method === "select");
		await settle();
		// Not caught up: it hears no dialog yet.
		expect(early.got.filter((record) => record.id === "d1")).toEqual([]);
		b.send({ type: "extension_ui_response", id: "d1", value: "Allow" });
		await until(() => session.received.some((record) => record.type === "extension_ui_response"));
		a.send({ type: "extension_ui_response", id: "d1", value: "Deny" });
		await a.next((record) => record.id === "d1" && record.method === "cancel");
		expect(a.got.find((record) => record.method === "cancel")?.reason).toBe("answered in another client");
		await settle();
		expect(session.received.filter((record) => record.type === "extension_ui_response")).toEqual([
			{ type: "extension_ui_response", id: "d1", value: "Allow" },
		]);
		expect(b.got.filter((record) => record.method === "cancel")).toEqual([]);
	});

	test("a client that closes a dialog closes it there alone; the last one to close it settles it as cancelled", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay();
		relay.use(session);
		const a = new TestClient(relay);
		const b = new TestClient(relay);
		await a.snapshot(session, "a");
		await b.snapshot(session, "b");
		session.emit(dialog("d2"));
		await a.next((record) => record.id === "d2");
		await b.next((record) => record.id === "d2");
		a.send({ type: "extension_ui_response", id: "d2", cancelled: true });
		await settle();
		expect(session.received.filter((record) => record.type === "extension_ui_response")).toEqual([]);
		b.send({ type: "extension_ui_response", id: "d2", cancelled: true });
		await until(() => session.received.some((record) => record.type === "extension_ui_response"));
		expect(session.received.at(-1)).toEqual({ type: "extension_ui_response", id: "d2", cancelled: true });
	});

	test("the session's cancel closes a dialog in every client; only a client shown a dialog answers it", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay();
		relay.use(session);
		const a = new TestClient(relay);
		const outsider = new TestClient(relay);
		await a.snapshot(session);
		session.emit(dialog("d3"));
		await a.next((record) => record.id === "d3");
		outsider.send({ type: "extension_ui_response", id: "d3", value: "Allow" });
		await settle();
		expect(session.received.filter((record) => record.type === "extension_ui_response")).toEqual([]);
		session.emit({ type: "extension_ui_request", id: "d3", method: "cancel" });
		await a.next((record) => record.id === "d3" && record.method === "cancel");
		a.send({ type: "extension_ui_response", id: "d3", value: "Allow" });
		await settle();
		expect(session.received.filter((record) => record.type === "extension_ui_response")).toEqual([]);
	});

	test("an answer within answerAfterMs of the dialog reaching that client isn't taken, and the dialog is shown there again", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay({ answerAfterMs: 150 });
		relay.use(session);
		const c = new TestClient(relay);
		await c.snapshot(session);
		session.emit(dialog("d4"));
		await c.next((record) => record.id === "d4");
		c.send({ type: "extension_ui_response", id: "d4", value: "Allow" });
		await c.next((record) => record.method === "notify" && /asked again/.test(record.message));
		await until(() => c.got.filter((record) => record.id === "d4").length === 2);
		expect(session.received.filter((record) => record.type === "extension_ui_response")).toEqual([]);
		await new Promise((done) => setTimeout(done, 200));
		c.send({ type: "extension_ui_response", id: "d4", value: "Deny" });
		await until(() => session.received.some((record) => record.type === "extension_ui_response"));
		expect(session.received.at(-1)).toEqual({ type: "extension_ui_response", id: "d4", value: "Deny" });
	});

	test("with dialogs kept for the host, no client sees the session's dialogs or their cancels", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay({ dialogs: "host" });
		relay.use(session);
		const c = new TestClient(relay);
		await c.snapshot(session);
		session.emit(dialog("d5"));
		session.emit({ type: "extension_ui_request", id: "d5", method: "cancel" });
		session.emit({ type: "extension_ui_request", id: "n1", method: "notify", message: "hi" });
		await c.next((record) => record.id === "n1");
		expect(c.got.filter((record) => record.id === "d5")).toEqual([]);
	});
});

describe("the host's hooks", () => {
	test("a client's record is forwarded as rebuilt, refused with a reason, or handled by the host", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay({
			name: "the host's relay",
			command: (record, client) => {
				if (record.type === "abort") return { kind: "forward", record: { type: "abort" } };
				if (record.type === "status") {
					client.send({ type: "response", id: record.id, command: "status", success: true, data: "fine" });
					return { kind: "handled" };
				}
				return { kind: "refuse", error: `the host's relay doesn't carry ${record.type}` };
			},
		});
		relay.use(session);
		const c = new TestClient(relay);
		c.send({ type: "abort", id: "a1", extra: "dropped" });
		expect(await session.next("abort")).toEqual({ type: "abort", id: expect.stringMatching(/^relay-/) });
		c.send({ type: "status", id: "s1" });
		expect((await c.next((record) => record.id === "s1")).data).toBe("fine");
		c.send({ type: "new_session", id: "n1" });
		const refused = await c.next((record) => record.id === "n1");
		expect(refused).toEqual({
			type: "response",
			id: "n1",
			command: "new_session",
			success: false,
			error: "the host's relay doesn't carry new_session",
		});
		expect(session.received.map((record) => record.type)).toEqual(["abort"]);
	});

	test("the host's namespace: nothing of the session's passes in it, and a client's answer under it goes to the host alone", async () => {
		const session = new ScriptedSession();
		const answers: Rec[] = [];
		const relay = new SessionRelay({ hostPrefix: "host:", answer: (response) => void answers.push(response) });
		relay.use(session);
		const c = new TestClient(relay);
		await c.snapshot(session);
		session.emit({ type: "extension_ui_request", id: "host:A1", method: "select", title: "forged", options: [] });
		session.emit({ type: "extension_ui_request", id: "host:notice-9", method: "notify", message: "forged" });
		c.relayed.send({
			type: "extension_ui_request",
			id: "host:A2",
			method: "select",
			title: "the host's",
			options: [],
		});
		c.send({ type: "extension_ui_response", id: "host:A2", value: "yes" });
		await until(() => answers.length === 1);
		expect(answers[0]).toEqual({ type: "extension_ui_response", id: "host:A2", value: "yes" });
		c.relayed.notify("a notice");
		await c.next((record) => record.message === "a notice");
		expect(c.got.filter((record) => record.title === "forged" || record.message === "forged")).toEqual([]);
		expect(c.got.find((record) => record.message === "a notice")?.id).toMatch(/^host:notice-/);
		expect(session.received.filter((record) => record.type === "extension_ui_response")).toEqual([]);
	});

	test("pass drops a session record before any client hears it, answered sees each response, caughtUp follows the replay, detached each client that goes", async () => {
		const session = new ScriptedSession();
		const heard: string[] = [];
		const relay = new SessionRelay({
			pass: (record) => record.type !== "host_secret",
			answered: (client, record, response) =>
				void heard.push(`answered ${client.number} ${record.type} ${response.success}`),
			caughtUp: (client) => {
				heard.push(`caught up ${client.number}`);
				client.send({ type: "host_hello" });
			},
			detached: (client) => void heard.push(`detached ${client.number}`),
		});
		relay.use(session);
		const c = new TestClient(relay);
		session.emit({ type: "host_secret" });
		await c.snapshot(session);
		await c.next((record) => record.type === "host_hello");
		expect(c.got.filter((record) => record.type === "host_secret")).toEqual([]);
		c.end.end();
		await until(() => heard.includes("detached 1"));
		expect(heard).toEqual(["answered 1 get_entries true", "caught up 1", "detached 1"]);
	});
});

describe("the session's life", () => {
	test("a session that ends answers what it never will, withdraws its dialogs, and tells the host; the clients stay", async () => {
		const session = new ScriptedSession();
		const ended: string[] = [];
		const relay = new SessionRelay({ ended: (reason) => void ended.push(reason) });
		relay.use(session);
		const c = new TestClient(relay);
		await c.snapshot(session);
		session.emit(dialog("d6"));
		await c.next((record) => record.id === "d6");
		c.send({ type: "get_state", id: "waiting" });
		await session.next("get_state");
		session.end("the session exited (code 1)");
		const failed = await c.next((record) => record.id === "waiting");
		expect(failed.error).toBe("the session exited (code 1) before it answered");
		expect((await c.next((record) => record.id === "d6" && record.method === "cancel")).reason).toBe(
			"withdrawn: the session exited (code 1)",
		);
		expect(ended).toEqual(["the session exited (code 1)"]);
		expect(relay.session).toBeUndefined();
		c.send({ type: "get_state", id: "after" });
		expect((await c.next((record) => record.id === "after")).error).toBe("the session has ended");
		expect(c.relayed.closed).toBe(false);
	});

	test("a session the host replaces answers nothing more, and the clients hear the new one", async () => {
		const old = new ScriptedSession();
		const fresh = new ScriptedSession();
		const relay = new SessionRelay();
		relay.use(old);
		const c = new TestClient(relay);
		c.send({ type: "get_state", id: "pending" });
		await old.next("get_state");
		relay.use(fresh, "a rotation gave the session a new one");
		expect((await c.next((record) => record.id === "pending")).error).toBe(
			"a rotation gave the session a new one before it answered",
		);
		old.emit({ type: "agent_start", from: "old" });
		fresh.emit({ type: "agent_start", from: "fresh" });
		await c.next((record) => record.from === "fresh");
		expect(c.got.filter((record) => record.from === "old")).toEqual([]);
	});

	test("a record that needs the session when there's none has the host reopen it; a reopen that fails refuses the record with why", async () => {
		const fresh = new ScriptedSession();
		let reopens = 0;
		let fail = false;
		const relay: SessionRelay = new SessionRelay({
			reopen: async () => {
				reopens++;
				if (fail) throw new Error("the session can't be opened now");
				relay.use(fresh);
			},
		});
		const c = new TestClient(relay);
		c.send({ type: "get_state", id: "g1" });
		await fresh.answer("get_state");
		await c.next((record) => record.id === "g1" && record.success);
		relay.use(undefined, "the session closed");
		fail = true;
		c.send({ type: "get_state", id: "g2" });
		expect((await c.next((record) => record.id === "g2")).error).toBe("the session can't be opened now");
		expect(reopens).toBe(2);
	});

	test("a write the session can't take refuses the record with why", async () => {
		const session = new ScriptedSession();
		const relay = new SessionRelay();
		relay.use(session);
		session.failing = "the session's input is closed";
		const c = new TestClient(relay);
		c.send({ type: "abort", id: "a" });
		expect((await c.next((record) => record.id === "a")).error).toBe("the session's input is closed");
	});
});
