// A relay of one RPC session to any number of clients: pi's TUI in client mode, or anything else
// that speaks pi's RPC records.

import type { Duplex } from "node:stream";
import { StringDecoder } from "node:string_decoder";
import { serializeJsonLine } from "../rpc/jsonl.ts";
import { InFlight } from "./in-flight.ts";
import type { RpcRecord, SessionPort } from "./session-port.ts";

/** What a client's record does, as a host's `command` hook decides. */
export type CommandVerdict =
	/** Written to the session: the client's record as it came, or `record`, one the host rebuilt from it. */
	| { kind: "forward"; record?: RpcRecord }
	/** Answered with this error, and written nowhere. */
	| { kind: "refuse"; error: string }
	/** The host answers it itself, with `client.send`, or doesn't answer it. */
	| { kind: "handled" };

/** One client of a relay. */
export interface RelayClient {
	/** Its number: counted from 1 by the relay, unless the host numbered it. */
	readonly number: number;
	/** Whether it has drawn the session's entries and what's in flight. Dialogs reach it from then on. */
	readonly caughtUp: boolean;
	/** Whether its connection has gone. */
	readonly closed: boolean;
	/** Sends it one record. A client that stops reading is disconnected, so the relay doesn't buffer for it without bound. */
	send(record: RpcRecord): void;
	/** Shows it a notice, under one of the host's ids. */
	notify(message: string, notifyType?: "info" | "warning" | "error"): void;
	/** Ends its connection. */
	close(): void;
}

/** How a relay serves its session, and the hooks through which a host sets its own policy. */
export interface SessionRelayOptions {
	/** What the relay calls itself in what it tells a client: "the relay" by default. */
	name?: string;
	/** The prefix of the ids under which the relay writes clients' records to the session: "relay-" by default. */
	routePrefix?: string;
	/**
	 * The prefix of the host's own ids: the relay's notices, and the host's dialogs (`relay:` by
	 * default). Nothing the session writes under one reaches a client. A client's answer to one goes
	 * to the `answer` hook, never to the session.
	 */
	hostPrefix?: string;
	/**
	 * Who answers the session's dialogs (select, confirm, input, editor). With `clients`, the
	 * default, every client that has caught up is shown each one, the first answer settles it, and
	 * the other clients are told it was answered elsewhere. With `host`, no client sees them,
	 * because the host answers them itself on its own handle on the session.
	 */
	dialogs?: "clients" | "host";
	/**
	 * How long a session dialog is shown in a client before an answer from that client counts: 0 by
	 * default. An earlier answer is dropped, and the dialog is shown there again. A select takes an
	 * Enter typed for the editor, so a dialog opened under someone's typing could be answered by a
	 * key they never meant for it.
	 */
	answerAfterMs?: number;
	/** The longest record a client may send: 8 MiB by default. A client that sends a longer one is disconnected. */
	maxRecordBytes?: number;
	/** How much the relay holds for a client that doesn't read: 64 MiB by default. Past it, the client is disconnected. */
	maxUnreadBytes?: number;
	/**
	 * What a client's record does (any but an extension_ui_response): forwarded as it came, the
	 * default; forwarded as rebuilt; refused; or handled by the host. A host that doesn't trust its
	 * clients rebuilds each record it forwards from the fields it allows, and refuses the rest.
	 */
	command?(record: RpcRecord, client: RelayClient): CommandVerdict | Promise<CommandVerdict>;
	/** A client's answer to one of the host's dialogs (an extension_ui_response under a host id). */
	answer?(response: RpcRecord, client: RelayClient): void;
	/**
	 * Whether one of the session's records reaches the clients, all of them by default. One that
	 * doesn't is not kept as in flight either. Responses aren't offered here: each goes to the client
	 * whose record it answers.
	 */
	pass?(record: RpcRecord): boolean;
	/** The session's response to a client's record, as the relay wrote it, just before the client hears it. */
	answered?(client: RelayClient, record: RpcRecord, response: RpcRecord): void;
	/** A client has drawn the session's entries and what's in flight. The host's waiting dialogs can go to it now. */
	caughtUp?(client: RelayClient): void;
	/** A client's connection has gone. */
	detached?(client: RelayClient): void;
	/**
	 * The session ended, on its own: its process exited, or its output closed. The relay has
	 * answered what it will never answer, and serves no session until the host calls `use()`.
	 */
	ended?(reason: string): void;
	/**
	 * Called when a client's record needs the session and the relay has none. The host gives the
	 * relay a session (`use()`) and resolves, or rejects with why it couldn't. The record is refused
	 * with that reason.
	 */
	reopen?(): Promise<void>;
	/** Where the relay says what it did on its own: a client disconnected, a hook that threw. */
	log?(line: string): void;
}

/**
 * A relay of one RPC session (pi in RPC mode) to any number of clients over any duplex stream: a
 * Unix socket, a pipe, a WebSocket's stream. It is the session's only writer.
 *
 * - A client's record goes to the session under an id of the relay's, and the session's response
 *   comes back to that client alone, under the client's id.
 * - A client's first `get_entries` without `since` is its snapshot. Right after the response, the
 *   relay sends what the session streams only once (`InFlight`), so a client that joins mid-run
 *   draws the run where it is. The live records follow.
 * - The session's dialogs go to every client that has caught up (see `dialogs`), a late client
 *   included. The first answer settles a dialog, and every other client that shows it is told
 *   with a `cancel` whose reason says where it went. A client that closes a dialog (Escape) closes
 *   it there alone. When the last client showing it closes it, it is settled as cancelled, as
 *   Escape in pi's own TUI does.
 * - A session the host replaces (`use()`), or one that ends, answers nothing more: the relay
 *   answers each client record still waiting with an error, and withdraws its dialogs. The clients
 *   stay, and follow the next session.
 *
 * The relay holds no policy of its own beyond that. Authentication, which records a client may
 * send, and the host's own dialogs (approvals, questions) are the host's, through the hooks above.
 */
export class SessionRelay {
	private readonly options: SessionRelayOptions;
	private readonly name: string;
	private readonly routePrefix: string;
	private readonly hostPrefix: string;
	private port: SessionPort | undefined;
	private unlisten: (() => void) | undefined;
	private flight = new InFlight();
	private readonly attached = new Set<Client>();
	/** The client records the session has yet to answer, by the relay's id for them. */
	private readonly routes = new Map<string, Route>();
	/** The session's dialogs waiting for an answer, by the session's id for them (with `dialogs: "clients"`). */
	private readonly dialogs = new Map<string, Dialog>();
	private nextRoute = 0;
	private nextClient = 0;
	private nextNotice = 0;

	constructor(options: SessionRelayOptions = {}) {
		this.options = options;
		this.name = options.name ?? "the relay";
		this.routePrefix = options.routePrefix ?? "relay-";
		this.hostPrefix = options.hostPrefix ?? "relay:";
	}

	/** The session the relay serves now, if any. */
	get session(): SessionPort | undefined {
		return this.port;
	}

	/** The clients attached now. */
	get clients(): ReadonlySet<RelayClient> {
		return this.attached;
	}

	/**
	 * Serves `port` as the session, or none. A session it served before is let go: what it will never
	 * answer now is answered with `reason` ("another session took its place before it answered"),
	 * and its dialogs are withdrawn. The clients stay, and hear the new session's records.
	 */
	use(port: SessionPort | undefined, reason = "another session took its place"): void {
		if (port === this.port) return;
		if (this.port) this.detach(reason);
		if (!port) return;
		this.port = port;
		const unlisten = port.listen({
			record: (record) => {
				if (this.port === port) this.fromSession(record);
			},
			end: (why) => {
				if (this.port !== port) return;
				this.detach(why);
				this.hook(() => this.options.ended?.(why));
			},
		});
		// A port that had ended already said so inside listen().
		if (this.port === port) this.unlisten = unlisten;
	}

	/**
	 * Serves the session on `stream`, a client's connection, until it closes. `buffered` is what the
	 * host has already read from the stream (past its own handshake), read as the client's.
	 */
	attach(stream: Duplex, options: { number?: number; buffered?: string } = {}): RelayClient {
		const number = options.number ?? ++this.nextClient;
		const client = new Client(stream, number, {
			maxUnreadBytes: this.options.maxUnreadBytes ?? 64 * 1024 * 1024,
			notice: () => `${this.hostPrefix}notice-${++this.nextNotice}`,
			log: (line) => this.log(line),
		});
		this.attached.add(client);
		stream.on("error", () => stream.destroy());
		// A client that has ended its side has gone, as a socket without half-open connections has.
		stream.on("end", () => stream.end());
		stream.on("close", () => this.gone(client));
		const maxRecordBytes = this.options.maxRecordBytes ?? 8 * 1024 * 1024;
		readLines(stream, options.buffered ?? "", maxRecordBytes, {
			line: (line) => this.line(client, line),
			tooLong: () => {
				client.notify(`${this.name} reads records of at most ${mebibytes(maxRecordBytes)}`, "error");
				// The notice goes before the connection does.
				stream.end(() => stream.destroy());
			},
		});
		return client;
	}

	/** Ends every client's connection and stops hearing the session, which the host still holds. */
	close(): void {
		this.unlisten?.();
		this.unlisten = undefined;
		this.port = undefined;
		for (const client of this.attached) client.close();
		this.attached.clear();
		this.routes.clear();
		this.dialogs.clear();
	}

	// --- The session's side.

	private fromSession(record: RpcRecord): void {
		if (record.type === "response") {
			this.response(record);
			return;
		}
		if (this.options.pass && !this.hook(() => this.options.pass?.(record), true)) return;
		if (record.type === "extension_ui_request") {
			// The host's namespace: a session can't forge the host's dialogs or notices.
			if (typeof record.id === "string" && record.id.startsWith(this.hostPrefix)) return;
			if (DIALOGS.has(String(record.method)) || record.method === "cancel") {
				if (this.options.dialogs !== "host") this.sessionDialog(record);
				return;
			}
		}
		this.flight.take(record);
		for (const client of this.attached) client.send(record);
	}

	private response(record: RpcRecord): void {
		const route = typeof record.id === "string" ? this.routes.get(record.id) : undefined;
		// A response to anything else answers the host's own record.
		if (!route) return;
		this.routes.delete(record.id as string);
		this.hook(() => this.options.answered?.(route.client, route.record, record));
		route.client.send({ ...record, id: route.id, command: route.command });
		if (route.snapshot && !route.client.caughtUp) this.catchUp(route.client);
	}

	/** What's in flight, for a client that has just had its snapshot, then the dialogs waiting. */
	private catchUp(client: Client): void {
		for (const record of this.flight.replay()) client.send(record);
		client.caughtUp = true;
		for (const dialog of this.dialogs.values()) if (!dialog.open.has(client)) this.show(client, dialog);
		this.hook(() => this.options.caughtUp?.(client));
	}

	private detach(reason: string): void {
		this.unlisten?.();
		this.unlisten = undefined;
		this.port = undefined;
		this.flight = new InFlight();
		for (const route of this.routes.values()) {
			route.client.send({
				type: "response",
				id: route.id,
				command: route.command,
				success: false,
				error: `${reason} before it answered`,
			});
		}
		this.routes.clear();
		for (const [id, dialog] of this.dialogs) {
			for (const client of dialog.open.keys()) client.send(cancel(id, `withdrawn: ${reason}`));
		}
		this.dialogs.clear();
	}

	// --- The session's dialogs.

	private sessionDialog(record: RpcRecord): void {
		const id = record.id;
		if (typeof id !== "string") return;
		if (record.method === "cancel") {
			// The session stopped waiting (its run was aborted, or the dialog timed out).
			const dialog = this.dialogs.get(id);
			this.dialogs.delete(id);
			if (dialog) for (const client of dialog.open.keys()) client.send(record);
			return;
		}
		const dialog: Dialog = { request: record, open: new Map() };
		this.dialogs.set(id, dialog);
		for (const client of this.attached) if (client.caughtUp) this.show(client, dialog);
	}

	private show(client: Client, dialog: Dialog): void {
		dialog.open.set(client, Date.now());
		client.send(dialog.request);
	}

	private answer(client: Client, record: RpcRecord): void {
		const id = record.id;
		if (typeof id !== "string") return;
		if (id.startsWith(this.hostPrefix)) {
			this.hook(() => this.options.answer?.(record, client));
			return;
		}
		const dialog = this.dialogs.get(id);
		// Only a client that was shown a dialog answers it.
		const shownAt = dialog?.open.get(client);
		if (!dialog || shownAt === undefined) return;
		if (record.cancelled === true) {
			dialog.open.delete(client);
			if (dialog.open.size === 0) this.settle(id, dialog, { type: "extension_ui_response", id, cancelled: true });
			return;
		}
		const wait = this.options.answerAfterMs ?? 0;
		if (Date.now() - shownAt < wait) {
			client.notify(
				`${this.name} didn't take that answer: it came within ${wait} ms of the question reaching this client, before it could be read. It's asked again.`,
				"warning",
			);
			this.show(client, dialog);
			return;
		}
		const response =
			typeof record.confirmed === "boolean"
				? { type: "extension_ui_response", id, confirmed: record.confirmed }
				: typeof record.value === "string"
					? { type: "extension_ui_response", id, value: record.value }
					: { type: "extension_ui_response", id, cancelled: true };
		this.settle(id, dialog, response, client);
	}

	/** Gives the session the first answer to its dialog, and closes the dialog in every other client. */
	private settle(id: string, dialog: Dialog, response: RpcRecord, by?: Client): void {
		this.dialogs.delete(id);
		try {
			this.port?.write(response);
		} catch (error) {
			this.log(`the session couldn't take the answer to ${id}: ${messageOf(error)}`);
		}
		for (const other of dialog.open.keys()) {
			if (other !== by) other.send(cancel(id, "answered in another client"));
		}
	}

	// --- The clients' side.

	private line(client: Client, line: string): void {
		if (!line.trim()) return;
		let record: unknown;
		try {
			record = JSON.parse(line);
		} catch {
			client.notify(`${this.name} reads one JSON record per line`, "error");
			return;
		}
		// A client's connection is a trust boundary: only objects are records.
		if (typeof record !== "object" || record === null || Array.isArray(record)) return;
		void this.fromClient(client, record as RpcRecord).catch((error) =>
			this.log(`client ${client.number}'s record failed: ${messageOf(error)}`),
		);
	}

	private async fromClient(client: Client, record: RpcRecord): Promise<void> {
		if (record.type === "extension_ui_response") {
			this.answer(client, record);
			return;
		}
		const id = record.id;
		if (!((typeof id === "string" && id.length <= 200) || (typeof id === "number" && Number.isFinite(id)))) {
			client.notify(`${this.name} answers records that carry an id`, "error");
			return;
		}
		const type = typeof record.type === "string" ? record.type : "";
		const refuse = (error: string) =>
			client.send({ type: "response", id, command: type || "unknown", success: false, error });
		let verdict: CommandVerdict = { kind: "forward" };
		if (this.options.command) {
			try {
				verdict = await this.options.command(record, client);
			} catch (error) {
				refuse(messageOf(error));
				return;
			}
		}
		switch (verdict.kind) {
			case "refuse":
				refuse(verdict.error);
				return;
			case "handled":
				return;
			case "forward":
				await this.forward(client, id, type, verdict.record ?? record, refuse);
				return;
		}
	}

	/** Writes a client's record to the session under an id of the relay's, so its response reaches that client alone. */
	private async forward(
		client: Client,
		id: string | number,
		type: string,
		record: RpcRecord,
		refuse: (error: string) => void,
	): Promise<void> {
		if (!this.port && this.options.reopen) {
			try {
				await this.options.reopen();
			} catch (error) {
				refuse(messageOf(error));
				return;
			}
		}
		const port = this.port;
		if (!port) {
			refuse("the session has ended");
			return;
		}
		if (client.closed) return;
		const routeId = `${this.routePrefix}${++this.nextRoute}`;
		const snapshot = record.type === "get_entries" && record.since === undefined;
		this.routes.set(routeId, { client, id, command: type, record, snapshot });
		try {
			port.write({ ...record, id: routeId });
		} catch (error) {
			this.routes.delete(routeId);
			refuse(messageOf(error));
		}
	}

	private gone(client: Client): void {
		if (!this.attached.delete(client)) return;
		client.closed = true;
		for (const [id, route] of this.routes) if (route.client === client) this.routes.delete(id);
		// A dialog it had open waits for the other clients, or the next one.
		for (const dialog of this.dialogs.values()) dialog.open.delete(client);
		this.hook(() => this.options.detached?.(client));
	}

	/** Runs a host's hook: one that throws is logged, and the relay goes on. */
	private hook<T>(run: () => T, fallback?: T): T | undefined {
		try {
			return run();
		} catch (error) {
			this.log(`a hook failed: ${messageOf(error)}`);
			return fallback;
		}
	}

	private log(line: string): void {
		try {
			this.options.log?.(line);
		} catch {
			// A log that can't be written costs nothing else.
		}
	}
}

/** The RPC dialogs: each waits for one answer. extension_ui_request's other methods are notices. */
const DIALOGS = new Set(["select", "confirm", "input", "editor"]);

/** A client record the session has yet to answer: whose it is, and the id the client gave it. */
interface Route {
	client: Client;
	id: string | number;
	command: string;
	/** The record as the relay wrote it to the session. */
	record: RpcRecord;
	/** Whether it is a snapshot (get_entries without since), after whose response the client is caught up. */
	snapshot: boolean;
}

/** One of the session's dialogs, and the clients that show it, each with when it was shown there. */
interface Dialog {
	request: RpcRecord;
	open: Map<Client, number>;
}

/** One client's connection. */
class Client implements RelayClient {
	readonly number: number;
	caughtUp = false;
	closed = false;
	private readonly stream: Duplex;
	private readonly context: { maxUnreadBytes: number; notice: () => string; log: (line: string) => void };

	constructor(
		stream: Duplex,
		number: number,
		context: { maxUnreadBytes: number; notice: () => string; log: (line: string) => void },
	) {
		this.stream = stream;
		this.number = number;
		this.context = context;
	}

	send(record: RpcRecord): void {
		const { stream } = this;
		if (this.closed || stream.destroyed || stream.writableEnded) return;
		if (stream.writableLength > this.context.maxUnreadBytes) {
			this.context.log(`client ${this.number} wasn't reading, so its connection was closed`);
			stream.destroy();
			return;
		}
		stream.write(serializeJsonLine(record));
	}

	notify(message: string, notifyType: "info" | "warning" | "error" = "info"): void {
		this.send({ type: "extension_ui_request", id: this.context.notice(), method: "notify", message, notifyType });
	}

	close(): void {
		this.stream.end();
	}
}

function cancel(id: string, reason: string): RpcRecord {
	return { type: "extension_ui_request", id, method: "cancel", reason };
}

/**
 * Reads a client's LF-terminated lines, `buffered` first. A line longer than `maxBytes` (counted in
 * UTF-16 units, which bounds its bytes within a factor of three) ends the reading.
 */
function readLines(
	stream: Duplex,
	buffered: string,
	maxBytes: number,
	on: { line: (line: string) => void; tooLong: () => void },
): void {
	const decoder = new StringDecoder("utf8");
	let partial = "";
	let stopped = false;
	const tooLong = () => {
		stopped = true;
		partial = "";
		on.tooLong();
	};
	const take = (text: string) => {
		// Only the new text is scanned, so a long line arriving in many chunks isn't scanned again for each.
		let start = 0;
		for (let i = text.indexOf("\n"); i >= 0 && !stopped; i = text.indexOf("\n", start)) {
			const line = partial + text.slice(start, i);
			partial = "";
			start = i + 1;
			if (line.length > maxBytes) return tooLong();
			on.line(line.endsWith("\r") ? line.slice(0, -1) : line);
		}
		if (stopped) return;
		partial += text.slice(start);
		if (partial.length > maxBytes) tooLong();
	};
	stream.on("data", (chunk: string | Buffer) => {
		if (!stopped) take(typeof chunk === "string" ? chunk : decoder.write(chunk));
	});
	take(buffered);
	stream.resume();
}

function mebibytes(bytes: number): string {
	const mib = 1024 * 1024;
	return bytes % mib === 0 ? `${bytes / mib} MiB` : `${bytes} bytes`;
}

function messageOf(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}
