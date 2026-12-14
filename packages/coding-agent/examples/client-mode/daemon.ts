#!/usr/bin/env node
/**
 * A minimal daemon on client mode's relay (`@earendil-works/pi-coding-agent/relay`). It holds one
 * pi session in RPC mode and serves it on a Unix socket to any number of `pi --client-socket`
 * clients. The relay does the rest:
 * - each client's commands reach the session, and their responses come back to that client alone;
 * - a client that attaches mid-run draws the run where it is;
 * - the session's dialogs reach every client, the first answer settles one, and the other clients
 *   close it.
 * The socket is the only check on who attaches, so it is made readable and writable by its owner
 * alone. A daemon that serves anyone else checks them itself, before it hands the connection to
 * `relay.attach()` (docs/client-mode.md, "Writing a host").
 *
 * Usage: node daemon.ts <socket> <command that runs pi --mode rpc>
 */

import { chmodSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { SessionRelay, spawnSession } from "@earendil-works/pi-coding-agent/relay";

const [socketPath, command] = process.argv.slice(2);
if (!socketPath || !command) {
	console.error("usage: node daemon.ts <socket> <command that runs pi --mode rpc>");
	process.exit(2);
}

const session = spawnSession(command);
const relay = new SessionRelay({
	log: (line) => console.error(`daemon: ${line}`),
	detached: (client) => console.error(`daemon: client ${client.number} detached`),
	ended: (reason) => {
		console.error(`daemon: ${reason}`);
		stop(0);
	},
});
relay.use(session);

rmSync(socketPath, { force: true });
const server = createServer((socket) => {
	const client = relay.attach(socket);
	console.error(`daemon: client ${client.number} attached`);
});
server.listen(socketPath, () => {
	chmodSync(socketPath, 0o600);
	console.error(`daemon: serving the session on ${socketPath}`);
});

function stop(code: number): void {
	relay.close();
	server.close();
	void session.close().then(() => process.exit(code));
}
process.on("SIGINT", () => stop(0));
process.on("SIGTERM", () => stop(0));
