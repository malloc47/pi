/**
 * Client mode's connection to a session that runs in another process: RPC's JSONL records over a
 * child's stdio (the session started by a command, such as a sandbox's launcher) or a Unix socket
 * (a session someone else holds, such as a gateway's relay).
 */

import { spawn } from "node:child_process";
import { connect } from "node:net";
import type { Readable, Writable } from "node:stream";
import { attachJsonlLineReader, serializeJsonLine } from "../rpc/jsonl.ts";
import type { RpcExtensionUIRequest, RpcExtensionUIResponse } from "../rpc/rpc-types.ts";

type Rec = Record<string, any>;

export interface RpcListener {
	/** Session events, in the order the session emitted them. */
	event(event: Rec): void;
	/** Dialogs and notices the session's extensions ask for. */
	uiRequest(request: RpcExtensionUIRequest): void;
	close(error: Error): void;
}

export class RpcConnection {
	private nextId = 0;
	private readonly pending = new Map<
		string,
		{ resolve: (data: any) => void; reject: (error: Error) => void; first?: () => void }
	>();
	private closedError: Error | undefined;
	/** What arrives before a listener is attached waits here. */
	private queued: Array<{ event: boolean; deliver: (listener: RpcListener) => void }> = [];
	private listener: RpcListener | undefined;

	private readonly output: Writable;
	private readonly end: () => Promise<void>;

	/**
	 * `closesWithInput` is false where something else says why the connection ended (a child's exit).
	 * Then a write that fails (EPIPE, from a child that has gone) waits a moment for that reason.
	 */
	private constructor(output: Writable, input: Readable, end: () => Promise<void>, closesWithInput = true) {
		this.output = output;
		this.end = end;
		attachJsonlLineReader(input, (line) => this.dispatch(line));
		if (closesWithInput) input.on("close", () => this.close(new Error("the session's connection closed")));
		output.on("error", (error) => {
			if (closesWithInput) this.close(error);
			else setTimeout(() => this.close(error), 1000).unref();
		});
	}

	/** Runs `command` with a shell and speaks RPC on its stdin and stdout; its stderr is passed through. */
	static spawn(command: string, cwd: string): RpcConnection {
		const child = spawn(command, { shell: true, cwd, stdio: ["pipe", "pipe", "inherit"] });
		const exited = new Promise<void>((resolve) => child.once("exit", () => resolve()));
		// The session ends with the client: it reads the end of its input, saves, and exits.
		const end = async () => {
			child.stdin.end();
			await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 3000))]);
		};
		const connection = new RpcConnection(child.stdin, child.stdout, end, false);
		// "close" comes once the child has exited and its output has been read, so the code is known.
		child.on("close", (code, signal) =>
			connection.close(new Error(`the session exited (${signal ?? `code ${code}`})`)),
		);
		child.on("error", (error) => connection.close(error));
		return connection;
	}

	/** Connects to a Unix socket that relays a session's RPC. */
	static socket(path: string): Promise<RpcConnection> {
		return new Promise((resolve, reject) => {
			const socket = connect(path);
			socket.once("error", reject);
			socket.once("connect", () => {
				socket.off("error", reject);
				resolve(new RpcConnection(socket, socket, async () => void socket.end()));
			});
		});
	}

	/**
	 * Sends a command and resolves with its response's data, or rejects with its error. `first` runs
	 * as the response is read, before anything after it, so a snapshot can drop what it covers.
	 */
	request<T = any>(command: Rec, first?: () => void): Promise<T> {
		if (this.closedError) return Promise.reject(this.closedError);
		const id = `client-${++this.nextId}`;
		return new Promise<T>((resolve, reject) => {
			this.pending.set(id, { resolve, reject, first });
			this.output.write(serializeJsonLine({ ...command, id }));
		});
	}

	/** Answers a dialog. The session takes the first answer to an id and drops any other. */
	respond(response: RpcExtensionUIResponse): void {
		if (!this.closedError) this.output.write(serializeJsonLine(response));
	}

	/** Forgets the events that arrived while no one listened: a snapshot taken now covers them. Dialogs stay. */
	dropQueued(): void {
		this.queued = this.queued.filter((item) => !item.event);
	}

	listen(listener: RpcListener): void {
		this.listener = listener;
		for (const item of this.queued.splice(0)) item.deliver(listener);
		if (this.closedError) listener.close(this.closedError);
	}

	/** Ends the connection: a spawned session exits (waited on briefly); a relayed one stays. */
	dispose(): Promise<void> {
		return this.end();
	}

	private deliver(event: boolean, deliver: (listener: RpcListener) => void): void {
		if (this.listener) deliver(this.listener);
		else this.queued.push({ event, deliver });
	}

	private dispatch(line: string): void {
		let record: Rec;
		try {
			record = JSON.parse(line);
		} catch {
			return;
		}
		if (record.type === "response") {
			const waiting = typeof record.id === "string" ? this.pending.get(record.id) : undefined;
			if (!waiting) return;
			this.pending.delete(record.id);
			waiting.first?.();
			if (record.success) waiting.resolve(record.data);
			else waiting.reject(new Error(String(record.error ?? `${record.command} failed`)));
		} else if (record.type === "extension_ui_request") {
			this.deliver(false, (listener) => listener.uiRequest(record as RpcExtensionUIRequest));
		} else {
			this.deliver(true, (listener) => listener.event(record));
		}
	}

	private close(error: Error): void {
		if (this.closedError) return;
		this.closedError = error;
		for (const waiting of this.pending.values()) waiting.reject(error);
		this.pending.clear();
		this.listener?.close(error);
	}
}
