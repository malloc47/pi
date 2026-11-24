import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, test } from "vitest";
import { parseArgs } from "../src/cli/args.ts";
import { type SessionEntry, SessionManager } from "../src/core/session-manager.ts";

const src = join(import.meta.dirname, "..", "src");
const read = (file: string) => readFileSync(join(src, file), "utf8");

/** Names a class body defines: fields, getters, and methods, one per line at the class's indent. */
function defined(text: string): Set<string> {
	return new Set(
		[...text.matchAll(/^\t(?:async |get |set |private |readonly |static )*([A-Za-z_]+)\s*[(<:=]/gm)].map((m) => m[1]),
	);
}

describe("client mode", () => {
	// RemoteAgentSession stands in for AgentSession by duck typing, so the type check can't see a
	// member a new pi release starts using; this does, at each bump.
	test("RemoteAgentSession defines every session member the interactive mode and footer use", () => {
		const used = new Set<string>();
		for (const file of ["modes/interactive/interactive-mode.ts", "modes/interactive/components/footer.ts"]) {
			for (const match of read(file).matchAll(/this\.session\.([A-Za-z_]+)/g)) used.add(match[1]);
		}
		const remote = defined(read("modes/client/remote-session.ts"));
		expect([...used].filter((name) => !remote.has(name))).toEqual([]);
	});

	test("the client's runtime defines every runtime member the interactive mode uses", () => {
		const used = new Set<string>();
		for (const match of read("modes/interactive/interactive-mode.ts").matchAll(/this\.runtimeHost\.([A-Za-z_]+)/g)) {
			used.add(match[1]);
		}
		const runtime = read("modes/client/remote-session.ts").split("private runtime(")[1];
		const members = new Set([...runtime.matchAll(/^\t\t\t(?:async |get )?([A-Za-z_]+)\s*\(/gm)].map((m) => m[1]));
		expect([...used].filter((name) => !members.has(name))).toEqual([]);
	});

	test("--client and --client-socket name the session", () => {
		expect(parseArgs(["--client", "pi --mode rpc"]).client).toBe("pi --mode rpc");
		expect(parseArgs(["--client-socket", "/run/s.sock"]).clientSocket).toBe("/run/s.sock");
	});

	test("mirrorEntries replaces or appends another process's entries, keeping the header and writing no file", () => {
		const mirror = SessionManager.inMemory("/tmp", { id: "remote-session" });
		mirror.appendThinkingLevelChange("off");
		const entry = (id: string, parentId: string | null): SessionEntry =>
			({
				type: "custom",
				customType: "x",
				data: id,
				id,
				parentId,
				timestamp: new Date(0).toISOString(),
			}) as SessionEntry;
		mirror.mirrorEntries([entry("a", null), entry("b", "a")], { replace: true });
		expect(mirror.getEntries().map((e) => e.id)).toEqual(["a", "b"]);
		expect(mirror.getSessionId()).toBe("remote-session");
		mirror.mirrorEntries([entry("b", "a"), entry("c", "b")], { leafId: "c" });
		expect(mirror.getEntries().map((e) => e.id)).toEqual(["a", "b", "c"]);
		expect(mirror.getBranch().map((e) => e.id)).toEqual(["a", "b", "c"]);
		expect(mirror.getSessionFile()).toBeUndefined();
	});
});
