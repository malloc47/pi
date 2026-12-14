// How a relay reaches the session it serves: the records the session writes, and its input.

import { type ChildProcess, spawn } from "node:child_process";
import type { Readable, Writable } from "node:stream";
import { attachJsonlLineReader, serializeJsonLine } from "../rpc/jsonl.ts";

/** One RPC record, a JSON object, as it crosses a connection. */
export type RpcRecord = Record<string, unknown>;

/** What hears a session: each record it writes, in order, and its end. */
export interface SessionListener {
	/** One record the session wrote. */
	record(record: RpcRecord): void;
	/** The session ended. `reason` says how ("the session exited (code 0)"). */
	end(reason: string): void;
}

/**
 * The session a relay serves. Any `pi --mode rpc` process will do: a child the relay started
 * (`spawnSession`), a pair of streams (`streamSession`), or a host's own handle on a session it
 * drives too, in which case the host's own records go under ids the relay doesn't use.
 */
export interface SessionPort {
	/** Hears the session's records until the returned function is called. */
	listen(listener: SessionListener): () => void;
	/** Writes one record to the session's input. Throws when the session can't take it. */
	write(record: RpcRecord): void;
}

/** A session on a pair of streams, the host's to end. */
export interface StreamSession extends SessionPort {
	/** Tells every listener the session ended, unless it already has. Records after it are dropped. */
	end(reason: string): void;
}

/** A session in a child process the relay started. */
export interface SpawnedSession extends SessionPort {
	readonly child: ChildProcess;
	/** Ends the session's input, then waits up to three seconds for it to save and exit. */
	close(): Promise<void>;
}

/**
 * A session on a pair of streams: what it writes arrives on `output`, one JSON object per
 * LF-terminated line, and records go to it on `input`. Its end is the output's close, or `end()`.
 */
export function streamSession(input: Writable, output: Readable): StreamSession {
	const session = jsonlSession(input, output);
	output.on("close", () => session.end("the session's output closed"));
	return session;
}

/**
 * Starts `command` with a shell and serves it as the session. The command runs pi in RPC mode,
 * directly or through a launcher such as a sandbox's. Its stderr is passed through, and its exit is
 * the session's end.
 */
export function spawnSession(command: string, options: { cwd?: string; env?: NodeJS.ProcessEnv } = {}): SpawnedSession {
	const child = spawn(command, {
		shell: true,
		cwd: options.cwd,
		env: options.env,
		stdio: ["pipe", "pipe", "inherit"],
	});
	const session = jsonlSession(child.stdin, child.stdout);
	// "close" comes once the child has exited and its output has been read, so the code is known.
	child.on("close", (code, signal) => session.end(`the session exited (${signal ?? `code ${code}`})`));
	child.on("error", (error) => session.end(`the session couldn't start: ${error.message}`));
	const exited = new Promise<void>((resolve) => child.once("close", () => resolve()));
	return {
		child,
		listen: (listener) => session.listen(listener),
		write: (record) => session.write(record),
		async close() {
			child.stdin.end();
			await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 3000).unref())]);
		},
	};
}

/** The records of a session on a pair of streams, whose end its caller decides. */
function jsonlSession(input: Writable, output: Readable): StreamSession {
	const listeners = new Set<SessionListener>();
	let ended: string | undefined;
	const end = (reason: string) => {
		if (ended !== undefined) return;
		ended = reason;
		for (const listener of [...listeners]) listener.end(reason);
		listeners.clear();
	};
	attachJsonlLineReader(output, (line) => {
		if (ended !== undefined) return;
		let record: unknown;
		try {
			record = JSON.parse(line);
		} catch {
			return;
		}
		// The session's output is a trust boundary for the relay's clients: only objects are records.
		if (typeof record !== "object" || record === null || Array.isArray(record)) return;
		for (const listener of [...listeners]) listener.record(record as RpcRecord);
	});
	// A write to a session that has gone fails here, after its end has said why.
	input.on("error", (error) => setTimeout(() => end(`the session's input failed: ${error.message}`), 1000).unref());
	return {
		listen(listener) {
			if (ended !== undefined) {
				listener.end(ended);
				return () => {};
			}
			listeners.add(listener);
			return () => void listeners.delete(listener);
		},
		write(record) {
			if (ended !== undefined) throw new Error(`the session has ended: ${ended}`);
			input.write(serializeJsonLine(record));
		},
		end,
	};
}
