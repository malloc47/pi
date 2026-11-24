#!/usr/bin/env node
/**
 * Client mode's demo relay, in the role a gateway would play: it holds one session (a command that
 * runs pi in RPC mode) and serves it on a Unix socket to any number of `pi --client-socket` clients.
 * It is the session's only writer.
 * - Every client gets every event, notice, and dialog.
 * - A client's commands reach the session under ids the relay makes, and their responses go back
 *   to that client alone.
 * - A dialog's first answer is passed on and settles it: later answers are dropped, and every other
 *   client is told the dialog is over (`method: "cancel"`), so it closes there too.
 * - A client that connects late gets the dialogs still waiting and the latest statuses and widgets.
 *
 * Usage: node relay.ts <socket> <command that runs pi --mode rpc>
 */

import { spawn } from "node:child_process";
import { rmSync } from "node:fs";
import { createServer, type Socket } from "node:net";
import type { Readable } from "node:stream";

type Rec = Record<string, any>;

const [socketPath, command] = process.argv.slice(2);
if (!socketPath || !command) {
	console.error("usage: node relay.ts <socket> <command that runs pi --mode rpc>");
	process.exit(2);
}

/** Splits a stream on LF only: JSON strings may hold U+2028, which a line reader would break on. */
function lines(stream: Readable, onLine: (line: string) => void): void {
	let buffer = "";
	stream.setEncoding("utf8");
	stream.on("data", (chunk: string) => {
		buffer += chunk;
		for (let i = buffer.indexOf("\n"); i >= 0; i = buffer.indexOf("\n")) {
			const line = buffer.slice(0, i);
			buffer = buffer.slice(i + 1);
			if (line) onLine(line);
		}
	});
}

const session = spawn(command, { shell: true, stdio: ["pipe", "pipe", "inherit"] });
const clients = new Map<Socket, number>();
/** Dialogs waiting on an answer, and the latest statuses and widgets, by key: a late client gets them. */
const waiting = new Map<string, string>();
const notices = new Map<string, string>();
/** Which client's command a relay id answers, and the id that client gave it. */
const routes = new Map<string, { client: Socket; id: unknown }>();
let nextRoute = 0;
let nextClient = 0;

const send = (client: Socket, record: Rec) => client.write(`${JSON.stringify(record)}\n`);

lines(session.stdout!, (line) => {
	let record: Rec;
	try {
		record = JSON.parse(line);
	} catch {
		return;
	}
	if (record.type === "response" && routes.has(record.id)) {
		const route = routes.get(record.id)!;
		routes.delete(record.id);
		send(route.client, { ...record, id: route.id });
		return;
	}
	if (record.type === "extension_ui_request") {
		if (["select", "confirm", "input", "editor"].includes(record.method)) waiting.set(record.id, line);
		else if (record.method === "cancel") waiting.delete(record.id);
		else if (record.method === "setStatus") notices.set(`status:${record.statusKey}`, line);
		else if (record.method === "setWidget") notices.set(`widget:${record.widgetKey}`, line);
	}
	for (const client of clients.keys()) client.write(`${line}\n`);
});
session.on("exit", (code, signal) => {
	console.error(`relay: the session exited (${signal ?? `code ${code}`})`);
	for (const client of clients.keys()) client.end();
	process.exit(0);
});

rmSync(socketPath, { force: true });
createServer((client) => {
	const number = ++nextClient;
	clients.set(client, number);
	console.error(`relay: client ${number} attached`);
	for (const line of [...notices.values(), ...waiting.values()]) client.write(`${line}\n`);
	lines(client, (line) => {
		let record: Rec;
		try {
			record = JSON.parse(line);
		} catch {
			return;
		}
		if (record.type === "extension_ui_response") {
			// The first answer settles the dialog, wherever it came from.
			if (!waiting.delete(record.id)) {
				console.error(`relay: client ${number}'s answer to ${record.id} came after it was settled; dropped`);
				return;
			}
			console.error(`relay: client ${number} answered ${record.id}`);
			session.stdin!.write(`${line}\n`);
			for (const other of clients.keys()) {
				if (other !== client) {
					send(other, {
						type: "extension_ui_request",
						id: record.id,
						method: "cancel",
						reason: `answered on client ${number}`,
					});
				}
			}
			return;
		}
		const id = `relay-${++nextRoute}`;
		routes.set(id, { client, id: record.id });
		session.stdin!.write(`${JSON.stringify({ ...record, id })}\n`);
	});
	client.on("error", () => {});
	client.on("close", () => {
		clients.delete(client);
		console.error(`relay: client ${number} detached`);
	});
}).listen(socketPath, () => console.error(`relay: serving the session on ${socketPath}`));
