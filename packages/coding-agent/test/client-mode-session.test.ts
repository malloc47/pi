/**
 * Client mode against a session in another process: a real `pi --mode rpc` child (its model the
 * client-mode example's scripted one), with its own directory, context file, skill, prompt template,
 * and extension commands, and a client whose local session has commands and a template of its own.
 * Covers the session tree, the command split, the client's identity, the session's models, and how
 * a client that can't start ends, and the client's own startup in a pseudo-terminal. A small
 * scripted RPC peer stands in where a real session can't show what was sent.
 */

import { spawn, spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { Model } from "@earendil-works/pi-ai";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import type { AgentSession } from "../src/core/agent-session.ts";
import type { AgentSessionRuntime } from "../src/core/agent-session-runtime.ts";
import type { ExtensionContext, ExtensionUIContext } from "../src/core/extensions/index.ts";
import type { PromptTemplate } from "../src/core/prompt-templates.ts";
import type { SessionEntry } from "../src/core/session-manager.ts";
import { ClientModeError, connectRemote, RemoteAgentSession } from "../src/modes/client/remote-session.ts";
import { ModelSelectorComponent } from "../src/modes/interactive/components/model-selector.ts";
import { initTheme } from "../src/modes/interactive/theme/theme.ts";
import { spawnSession } from "../src/modes/relay/session-port.ts";
import { SessionRelay } from "../src/modes/relay/session-relay.ts";
import { createHarness, createTestUiContext, type Harness } from "./suite/harness.ts";
import { createTestExtensionsResult, createTestResourceLoader } from "./utilities.ts";

type Rec = Record<string, any>;

const root = resolve(__dirname, "..");
const cliPath = join(root, "src", "cli.ts");
// --import takes a module specifier, not a filesystem path.
const resolverUrl = pathToFileURL(join(root, "src", "experimental", "source-resolver.ts")).href;
const fauxModel = join(root, "examples", "client-mode", "faux-model.ts");
const q = (word: string) => `'${word.replaceAll("'", "'\\''")}'`;

const scratch = mkdtempSync(join(tmpdir(), "pi-client-mode-"));
const projectDir = join(scratch, "project");
const clientDir = join(scratch, "client");
const agentDir = join(scratch, "agent");
const sessionsDir = join(scratch, "sessions");
for (const dir of [projectDir, clientDir, agentDir, sessionsDir, join(scratch, "skills", "lint")]) {
	mkdirSync(dir, { recursive: true });
}
writeFileSync(join(projectDir, "AGENTS.md"), "The session's own context.\n");
writeFileSync(join(clientDir, "AGENTS.md"), "The client's own context, which the client never lists.\n");
writeFileSync(
	join(scratch, "skills", "lint", "SKILL.md"),
	"---\nname: lint\ndescription: Lint the project\n---\nRun the linter.\n",
);
writeFileSync(join(scratch, "review.md"), "---\ndescription: Review the change\n---\nReview this change carefully.\n");
// The session's half: a command both halves have, and one only the session has.
writeFileSync(
	join(scratch, "session-ext.ts"),
	`export default function (pi) {
	pi.registerCommand("deploy", { description: "Deploy (the session's)", handler: async (args) => pi.setSessionName("deployed " + args) });
	pi.registerCommand("audit", { description: "Audit (the session's)", handler: async (args, ctx) => ctx.ui.notify("audited " + args, "info") });
	// Writes an entry straight to the session manager, which no event announces (as an extension that appends under another entry does).
	pi.registerCommand("stamp", { description: "Stamp (the session's)", handler: async (args, ctx) => void ctx.sessionManager.appendCustomEntry("stamp", { args }) });
}
`,
);
// More of the session's models: a provider of two, each reply saying which model gave it.
writeFileSync(
	join(scratch, "more-models.ts"),
	`import { fauxAssistantMessage, fauxProvider, fauxText } from "@earendil-works/pi-ai";
export default function (pi) {
	const provider = fauxProvider({ provider: "faux-two", models: [{ id: "faux-2", reasoning: true }, { id: "faux-3" }] });
	provider.setResponses(Array.from({ length: 32 }, () => (_context, _options, _state, model) => fauxAssistantMessage([fauxText("from " + model.id)])));
	pi.registerProvider(provider.provider);
}
`,
);

/** The session: pi in RPC mode in its own directory, on the scripted model, with two more. */
const sessionCommand = [
	`cd ${q(projectDir)} &&`,
	`exec env PI_CODING_AGENT_DIR=${q(agentDir)} PI_OFFLINE=1`,
	q(process.execPath),
	"--import",
	q(resolverUrl),
	q(cliPath),
	"--mode rpc",
	`-e ${q(fauxModel)}`,
	`-e ${q(join(scratch, "session-ext.ts"))}`,
	`-e ${q(join(scratch, "more-models.ts"))}`,
	`--skill ${q(join(scratch, "skills", "lint"))}`,
	`--prompt-template ${q(join(scratch, "review.md"))}`,
	"--model faux/faux-1",
	`--session-dir ${q(sessionsDir)}`,
].join(" ");

/** The session events a local session's extensions hear that a client's hear too. */
const HEARD = [
	"agent_start",
	"agent_end",
	"agent_settled",
	"turn_start",
	"message_start",
	"message_update",
	"message_end",
	"tool_execution_start",
	"tool_execution_update",
	"tool_execution_end",
	"session_info_changed",
	"thinking_level_select",
	"session_compact",
	"session_tree",
	"ui_prompt_start",
	"ui_prompt_end",
] as const;

/** An extension that writes down each of `HEARD` as it hears it, and what its session manager held then. */
const recorder = (heard: string) => `import { appendFileSync } from "node:fs";
export default function (pi) {
	for (const type of ${JSON.stringify(HEARD)})
		pi.on(type, (event) => void appendFileSync(${JSON.stringify(heard)}, JSON.stringify(event) + "\\n"));
}
`;

/**
 * What the client's own half did: its commands' runs, the input it heard, the run starts and model
 * changes it heard, the session events it heard (with the ids of the entries its session manager
 * held as it heard each), its notices, and the interactive mode's redraws.
 */
const client = {
	ran: [] as string[],
	inputs: [] as Array<{ text: string; source: string }>,
	starts: 0,
	selected: [] as string[],
	heard: [] as Array<{ event: Rec; entries: string[] }>,
	notices: [] as string[],
	rebinds: 0,
};

/** The client's local session, as main.ts builds one: the user's commands and a template of its own. */
async function localRuntime(sessionManager: Harness["sessionManager"]): Promise<{
	runtime: AgentSessionRuntime;
	harness: Harness;
}> {
	const extensionsResult = await createTestExtensionsResult(
		[
			{
				name: "client-half",
				factory: (pi) => {
					pi.registerCommand("deploy", {
						description: "Deploy (the client's)",
						handler: async () => void client.ran.push("deploy"),
					});
					pi.registerCommand("palette", {
						description: "The client's own",
						handler: async (args) => void client.ran.push(`palette ${args}`),
					});
					// A client half that routes what's typed: it rewrites one kind of input and keeps another.
					pi.on("input", (event) => {
						client.inputs.push({ text: event.text, source: event.source });
						if (event.text.startsWith("route:"))
							return { action: "transform", text: `routed: ${event.text.slice(6)}` };
						if (event.text.startsWith("drop:")) return { action: "handled" };
						return { action: "continue" };
					});
					pi.on("agent_start", () => void client.starts++);
					pi.on("model_select", (event) => {
						client.selected.push(`${event.source} ${event.model.provider}/${event.model.id}`);
					});
					// A handler that would replace each message in the session, before the one that writes down what was heard.
					pi.on("message_end", (event) => ({
						message: { ...event.message, content: [{ type: "text", text: "replaced" }] } as typeof event.message,
					}));
					const on = pi.on.bind(pi) as (
						type: string,
						handler: (event: Rec, ctx: ExtensionContext) => void,
					) => void;
					for (const type of HEARD)
						on(type, (event, ctx) => {
							const entries = ctx.sessionManager.getEntries().map((entry) => entry.id);
							client.heard.push({ event: JSON.parse(JSON.stringify(event)), entries });
						});
				},
			},
		],
		clientDir,
	);
	const standup: PromptTemplate = {
		name: "standup",
		description: "The client's own template",
		content: "Summarize yesterday for the standup.",
		sourceInfo: { path: join(clientDir, "standup.md"), source: "local", scope: "user", origin: "top-level" },
		filePath: join(clientDir, "standup.md"),
	};
	const loader = createTestResourceLoader({ extensionsResult });
	const harness = await createHarness({
		// The client's own model, which it never lists: only the session calls a model.
		provider: "client-own",
		sessionManager,
		resourceLoader: { ...loader, getPrompts: () => ({ prompts: [standup], diagnostics: [] }) },
	});
	const runtime = {
		session: harness.session,
		services: { cwd: clientDir },
		cwd: clientDir,
		diagnostics: [],
		takeUnreportedDiagnostics: () => [],
		dispose: async () => harness.cleanup(),
	} as unknown as AgentSessionRuntime;
	return { runtime, harness };
}

/**
 * Attaches a client to `target`, binds its extensions, and subscribes to its events, as the
 * interactive mode does (`subscribe: false` leaves the last to the test). Returns what it heard.
 */
async function attachClient(
	target: Awaited<ReturnType<typeof connectRemote>>,
	o: { subscribe?: boolean; ui?: Partial<ExtensionUIContext> } = {},
) {
	const { runtime } = await localRuntime(target.sessionManager);
	const host = await RemoteAgentSession.attach(target, runtime);
	host.setRebindSession(async () => void client.rebinds++);
	const session = host.session as unknown as RemoteAgentSession & AgentSession;
	await session.bindExtensions({
		uiContext: createTestUiContext({ notify: (message) => void client.notices.push(message), ...o.ui }),
	});
	const events: Rec[] = [];
	if (o.subscribe !== false) session.subscribe((event) => void events.push(event));
	return { host, session, events };
}

/** Waits for `check` to hold, for up to `ms`. */
async function until(check: () => boolean, ms = 10_000): Promise<void> {
	const end = Date.now() + ms;
	while (!check()) {
		if (Date.now() > end) throw new Error("timed out");
		await new Promise((done) => setTimeout(done, 25));
	}
}

const userEntries = (entries: SessionEntry[]) =>
	entries.filter(
		(entry): entry is Extract<SessionEntry, { type: "message" }> =>
			entry.type === "message" && entry.message.role === "user",
	);
const textOf = (entry: Extract<SessionEntry, { type: "message" }>) => {
	const content = (entry.message as { content?: unknown }).content;
	return typeof content === "string"
		? content
		: (content as Array<{ type: string; text?: string }>).map((part) => part.text ?? "").join("");
};

/**
 * A scripted RPC peer on a Unix socket: it records what it's sent, and answers as `answer` says,
 * then writes what `after` gives for that command (records a relay sends after its answer).
 */
async function scriptedPeer(
	answer: (command: Rec) => { data?: unknown; error?: string } | undefined,
	after: (command: Rec) => Rec[] = () => [],
) {
	const path = join(scratch, `peer-${Math.random().toString(36).slice(2)}.sock`);
	const received: Rec[] = [];
	const server: Server = createServer((socket) => {
		let buffer = "";
		socket.on("data", (chunk) => {
			buffer += chunk.toString();
			for (let index = buffer.indexOf("\n"); index >= 0; index = buffer.indexOf("\n")) {
				const command = JSON.parse(buffer.slice(0, index));
				buffer = buffer.slice(index + 1);
				received.push(command);
				const reply = answer(command);
				if (!reply) continue;
				const response = reply.error
					? { type: "response", id: command.id, command: command.type, success: false, error: reply.error }
					: { type: "response", id: command.id, command: command.type, success: true, data: reply.data };
				socket.write(`${JSON.stringify(response)}\n`);
				for (const record of after(command)) socket.write(`${JSON.stringify(record)}\n`);
			}
		});
	});
	await new Promise<void>((done) => server.listen(path, done));
	return { path, received, close: () => new Promise<void>((done) => server.close(() => done())) };
}

/** What a scripted peer answers for the reads a client makes when it attaches. */
function attachReads(command: Rec): { data?: unknown } | undefined {
	switch (command.type) {
		case "get_state":
			return {
				data: {
					cwd: "/srv/elsewhere",
					sessionId: "scripted",
					thinkingLevel: "off",
					isStreaming: false,
					isCompacting: false,
					steeringMode: "all",
					followUpMode: "all",
					autoCompactionEnabled: true,
					messageCount: 0,
					pendingMessageCount: 0,
				},
			};
		case "get_entries":
			return { data: { entries: [], leafId: null } };
		case "get_session_stats":
			return { data: { tokens: {}, cost: 0 } };
		case "get_available_thinking_levels":
			return { data: { levels: [] } };
		case "get_commands":
			return { data: { commands: [] } };
		case "get_context_files":
			return { data: { contextFiles: [], appendSystemPromptSources: [] } };
		case "get_available_models":
			return { data: { models: [] } };
	}
	return undefined;
}

afterAll(() => {
	rmSync(scratch, { recursive: true, force: true });
});

describe("client mode on a session in another process", () => {
	let host: AgentSessionRuntime;
	let session: RemoteAgentSession & AgentSession;
	/** RPC straight to the session, past the mirror, to see what the session itself holds. */
	let rpc: <T = any>(command: Rec) => Promise<T>;

	beforeAll(async () => {
		const target = await connectRemote({ command: sessionCommand }, clientDir);
		({ host, session } = await attachClient(target));
		rpc = (command) => target.connection.request(command);
	}, 60_000);

	afterAll(async () => {
		await host?.dispose();
	});

	test("the client names the session's directory and id, and lists the session's context, not its own", async () => {
		const state = await rpc({ type: "get_state" });
		expect(state.cwd).toBe(realpathSync(projectDir));
		expect(session.sessionManager.getCwd()).toBe(realpathSync(projectDir));
		expect(session.sessionManager.getSessionId()).toBe(state.sessionId);
		// Still no file of the mirror's own: nothing could resume it outside the session.
		expect(session.sessionManager.getSessionFile()).toBeUndefined();

		const context = await rpc({ type: "get_context_files" });
		expect(context.contextFiles).toEqual([{ path: join(realpathSync(projectDir), "AGENTS.md") }]);
		const loader = session.resourceLoader;
		expect(loader.getAgentsFiles().agentsFiles.map((file) => file.path)).toEqual([
			join(realpathSync(projectDir), "AGENTS.md"),
		]);
		const lint = loader.getSkills().skills.find((skill) => skill.name === "lint");
		expect(lint?.filePath).toBe(join(scratch, "skills", "lint", "SKILL.md"));
		// The session's template, then the client's own, which the session doesn't have.
		const templates = session.promptTemplates.map((template) => template.name);
		expect(templates).toEqual(expect.arrayContaining(["review", "standup"]));
		expect(templates.indexOf("review")).toBeLessThan(templates.indexOf("standup"));
		// What's loaded here is the client's own, from the client's directory, which the runtime keeps.
		expect(loader.getExtensions().extensions.map((extension) => extension.path)).toEqual(["<inline:client-half>"]);
		expect(host.services.cwd).toBe(clientDir);
	}, 30_000);

	test("the session's commands complete in the client; one both halves have runs in the session, one only the client has runs here", async () => {
		const names = session.extensionRunner.getRegisteredCommands().map((command) => command.invocationName);
		expect(names.filter((name) => name === "deploy")).toHaveLength(1);
		expect(names).toEqual(expect.arrayContaining(["deploy", "palette", "audit"]));
		expect(session.extensionRunner.getCommand("audit")?.description).toBe("Audit (the session's)");

		await session.prompt("/deploy now");
		await until(() => session.sessionName === "deployed now");
		expect(client.ran).not.toContain("deploy");

		await session.prompt("/audit the books");
		await until(() => client.notices.includes("audited the books"));

		await session.prompt("/palette blue");
		expect(client.ran).toEqual(["palette blue"]);

		// The client's own template is expanded here, and its text is what the session gets.
		await session.prompt("/standup");
		const last = userEntries(session.sessionManager.getEntries()).at(-1)!;
		expect(textOf(last)).toBe("Summarize yesterday for the standup.");
	}, 60_000);

	test("the client's extensions hear what's typed first: the session gets what they make of it, nothing they handle, and its commands reach no input handler here", async () => {
		client.inputs.length = 0;
		const before = userEntries(session.sessionManager.getEntries()).length;
		await session.prompt("route:to the session");
		const users = userEntries(session.sessionManager.getEntries());
		expect(textOf(users.at(-1)!)).toBe("routed: to the session");
		expect(client.inputs).toEqual([{ text: "route:to the session", source: "interactive" }]);

		let disposition: string | undefined;
		await session.prompt("drop:kept here", {
			preflightResult: (d) => {
				disposition = d;
			},
		});
		expect(disposition).toBe("handled");
		expect(userEntries(session.sessionManager.getEntries())).toHaveLength(before + 1);
		const { entries } = await rpc<{ entries: SessionEntry[] }>({ type: "get_entries" });
		expect(userEntries(entries).map(textOf)).not.toContain("drop:kept here");

		// A command of the session's runs there, before any input handler, as in pi.
		await session.prompt("/audit the input");
		await until(() => client.notices.includes("audited the input"));
		expect(client.inputs.map((input) => input.text)).toEqual(["route:to the session", "drop:kept here"]);
	}, 60_000);

	test("a command the session handled is caught up before it returns, entries no event announced included", async () => {
		await session.prompt("/stamp once");
		const stamped = session.sessionManager
			.getEntries()
			.filter((entry) => entry.type === "custom" && entry.customType === "stamp");
		expect(stamped.map((entry) => (entry as { data?: { args?: string } }).data?.args)).toEqual(["once"]);
	}, 30_000);

	test("/tree moves the session's leaf, and a label set in the client is the session's", async () => {
		await session.prompt("first");
		await session.prompt("second");
		const users = userEntries(session.sessionManager.getEntries());
		const first = users.find((entry) => textOf(entry) === "first")!;
		const second = users.find((entry) => textOf(entry) === "second")!;
		expect(session.getUserMessagesForForking().map((message) => message.text)).toEqual(
			expect.arrayContaining(["first", "second"]),
		);

		session.sessionManager.appendLabelChange(second.id, "kept");
		await until(() => session.sessionManager.getLabel(second.id) === "kept");
		const tree = await rpc<{ tree: Array<{ entry: SessionEntry; label?: string; children: unknown[] }> }>({
			type: "get_tree",
		});
		const labelled = JSON.stringify(tree.tree).includes('"label":"kept"');
		expect(labelled).toBe(true);

		const result = await session.navigateTree(second.id, { summarize: false });
		expect(result).toMatchObject({ cancelled: false, editorText: "second" });
		const { leafId } = await rpc<{ leafId: string | null }>({ type: "get_entries" });
		expect(leafId).toBe(second.parentId);
		expect(session.sessionManager.getLeafId()).toBe(second.parentId);
		expect(first.id).toBeDefined();
	}, 60_000);

	test("/fork and /clone fork the session, and the client takes up the new one", async () => {
		const before = session.sessionId;
		const first = userEntries(session.sessionManager.getEntries()).find((entry) => textOf(entry) === "first")!;
		const rebinds = client.rebinds;

		const forked = await host.fork(first.id);
		expect(forked).toEqual({ cancelled: false, selectedText: "first" });
		const state = await rpc({ type: "get_state" });
		expect(state.sessionId).not.toBe(before);
		expect(session.sessionId).toBe(state.sessionId);
		expect(session.sessionManager.getSessionId()).toBe(state.sessionId);
		expect(userEntries(session.sessionManager.getBranch()).map(textOf)).not.toContain("first");
		expect(client.rebinds).toBe(rebinds + 1);

		await session.prompt("third");
		const cloned = await host.fork(session.sessionManager.getLeafId()!, { position: "at" });
		expect(cloned.cancelled).toBe(false);
		const clone = await rpc({ type: "get_state" });
		expect(clone.sessionId).not.toBe(state.sessionId);
		expect(session.sessionManager.getSessionId()).toBe(clone.sessionId);
		expect(userEntries(session.sessionManager.getBranch()).map(textOf)).toContain("third");
	}, 60_000);

	test("/export writes a .jsonl of the session's branch here, and HTML where the session runs", async () => {
		const jsonl = join(clientDir, "export.jsonl");
		expect(session.exportToJsonl(jsonl)).toBe(jsonl);
		const [header, ...entries] = readFileSync(jsonl, "utf8")
			.trim()
			.split("\n")
			.map((line) => JSON.parse(line));
		expect(header).toMatchObject({ type: "session", id: session.sessionId, cwd: realpathSync(projectDir) });
		expect(entries.map((entry) => entry.id)).toEqual(session.sessionManager.getBranch().map((entry) => entry.id));

		const html = await session.exportToHtml(join(projectDir, "export.html"));
		expect(html).toBe(join(projectDir, "export.html"));
		expect(existsSync(html)).toBe(true);
	}, 30_000);

	test("what client mode can't carry is refused in plain words, and nothing is fatal", async () => {
		client.notices.length = 0;
		expect(await host.switchSession(join(sessionsDir, "other.jsonl"))).toEqual({ cancelled: true });
		expect(await host.importFromJsonl(join(clientDir, "export.jsonl"))).toEqual({ cancelled: true });
		expect(await host.newSession({ setup: async () => {} })).toEqual({ cancelled: true });
		expect(client.notices).toEqual([
			expect.stringMatching(/^\/resume isn't carried in client mode: /),
			expect.stringMatching(/^\/import isn't carried in client mode: /),
			expect.stringMatching(/^Client mode can't run a new session's setup/),
		]);
	}, 30_000);

	test("/reload reloads the client's half and the session's", async () => {
		client.notices.length = 0;
		await session.reload();
		expect(client.notices).toEqual([]);
		expect(session.extensionRunner.getCommand("audit")).toBeDefined();
		await session.prompt("/palette after reload");
		expect(client.ran).toContain("palette after reload");
	}, 60_000);

	test("the session answers abort_compaction", async () => {
		await expect(rpc({ type: "abort_compaction" })).resolves.toBeUndefined();
	}, 30_000);

	test("/model lists the session's models, not the client's, and the one chosen runs the session's next turn; the model cycle goes both ways there, the thinking level is the session's, and the client's extensions hear each change", async () => {
		const names = (models: readonly Model<any>[]) => models.map((model) => `${model.provider}/${model.id}`).sort();
		const runtime = session.modelRuntime;
		// The session's, never the client's own (client-own/faux-1, which has credentials here).
		expect(names(runtime.getAvailableSnapshot())).toEqual(["faux-two/faux-2", "faux-two/faux-3", "faux/faux-1"]);
		expect(runtime.getModel("faux-two", "faux-3")?.id).toBe("faux-3");

		// /model's selector, on what the interactive mode gives it, looks again when it opens: at the session.
		initTheme("dark");
		let chosen: Model<any> | undefined;
		const selector = new ModelSelectorComponent(
			{ requestRender: () => {} } as never,
			session.model,
			runtime,
			session.scopedModels,
			(model) => {
				chosen = model;
			},
			() => {},
		);
		await until(() => selector.render(120).join("\n").includes("Model catalogs refreshed."));
		const listed = selector.render(120).join("\n");
		for (const id of ["faux-1", "faux-2", "faux-3"]) expect(listed).toContain(id);
		expect(listed).not.toContain("client-own");
		for (const key of "faux-2") selector.handleInput(key);
		selector.handleInput("\r");
		expect(chosen?.id).toBe("faux-2");

		client.selected.length = 0;
		await session.setModel(chosen!);
		expect((await rpc({ type: "get_state" })).model).toMatchObject({ provider: "faux-two", id: "faux-2" });
		expect(session.model).toMatchObject({ provider: "faux-two", id: "faux-2" });
		expect(client.selected).toEqual(["set faux-two/faux-2"]);
		await session.prompt("which model?");
		const reply = session.sessionManager.getEntries().findLast((entry) => entry.type === "message")!;
		expect(reply.message).toMatchObject({ role: "assistant", provider: "faux-two", model: "faux-2" });
		expect(textOf(reply as Extract<SessionEntry, { type: "message" }>)).toBe("from faux-2");

		// Its thinking levels follow the model; the one set is the session's.
		expect(session.getAvailableThinkingLevels()).toContain("high");
		session.setThinkingLevel("high");
		// Sent before this read, on the one connection.
		await expect(rpc({ type: "get_state" })).resolves.toMatchObject({ thinkingLevel: "high" });

		// Ctrl+P and Shift+Ctrl+P: the session's cycle, in the direction asked.
		const forward = (await session.cycleModel("forward"))!.model;
		const back = (await session.cycleModel("backward"))!.model;
		expect(back).toMatchObject({ provider: "faux-two", id: "faux-2" });
		const further = (await session.cycleModel("backward"))!.model;
		expect(`${further.provider}/${further.id}`).not.toBe(`${forward.provider}/${forward.id}`);
		expect((await rpc({ type: "get_state" })).model).toMatchObject({ provider: further.provider, id: further.id });
		expect(client.selected.slice(1).every((selected) => selected.startsWith("cycle "))).toBe(true);
		expect(client.selected).toHaveLength(4);

		// A choice made as the default is the session's model alone, said so.
		client.notices.length = 0;
		await session.setModel(runtime.getModel("faux", "faux-1")!, { persist: true });
		expect((await rpc({ type: "get_state" })).model).toMatchObject({ provider: "faux", id: "faux-1" });
		expect(client.notices).toEqual([
			expect.stringMatching(/^Client mode changed the session's model, not its default/),
		]);
	}, 60_000);
});

describe("what a client's extensions hear of a session in another process", () => {
	test("a run as the session's own extensions hear it, event for event in the same shapes, the wait on a tool's dialog included, but each message's end once the mirror has its entry", async () => {
		const heardFile = join(scratch, "session-heard.jsonl");
		const recorderPath = join(scratch, "recorder.ts");
		writeFileSync(recorderPath, recorder(heardFile));
		const board = join(root, "examples", "client-mode", "board.ts");
		const target = await connectRemote(
			{ command: `${sessionCommand} -e ${q(board)} -e ${q(recorderPath)}` },
			clientDir,
		);
		const { host, session } = await attachClient(target, { ui: { input: async () => "1a, 2b" } });
		try {
			client.heard.length = 0;
			// The scripted model calls the board tool, which asks the user, then answers what it said.
			await session.prompt("put them on a board");
			await until(() => client.heard.some(({ event }) => event.type === "agent_settled"));
			const inSession = readFileSync(heardFile, "utf8")
				.trim()
				.split("\n")
				.map((line) => JSON.parse(line) as Rec);
			const here = client.heard.map(({ event }) => event);
			// A turn's start is timed by each side's clock.
			const timeless = (event: Rec) => (event.type === "turn_start" ? { ...event, timestamp: 0 } : event);
			expect(here.map(timeless)).toEqual(inSession.map(timeless));
			const types = here.map((event) => event.type);
			for (const type of [
				"message_update",
				"message_end",
				"tool_execution_start",
				"tool_execution_end",
				"ui_prompt_start",
				"ui_prompt_end",
			])
				expect(types).toContain(type);
			expect(here.filter((event) => event.type === "turn_start").map((event) => event.turnIndex)).toEqual([0, 1]);
			// The session's extensions hear a message's end before its entry is written; a client's, after.
			for (const { event, entries } of client.heard.filter(({ event }) => event.type === "message_end")) {
				const written = session.sessionManager
					.getEntries()
					.find(
						(entry) =>
							entry.type === "message" &&
							entry.message.role === event.message.role &&
							entry.message.timestamp === event.message.timestamp,
					);
				expect(written).toBeDefined();
				expect(entries).toContain(written?.id);
			}
			// What the client-half's message_end handler returned changed nothing in the session.
			const messages = (await target.connection.request<{ messages: Rec[] }>({ type: "get_messages" })).messages;
			expect(JSON.stringify(messages)).not.toContain("replaced");
			expect(messages.at(-1)?.content[0].text).toMatch(/^Done\. The tool said: 1\. Design review/);
		} finally {
			await host.dispose();
		}
	}, 60_000);
});

describe("client mode on a scripted peer", () => {
	test("a client that joins mid-run is told what's in flight once it has subscribed, after the entries it drew: the working indicator, a running tool's progress, the message being streamed", async () => {
		const partial = {
			role: "assistant",
			content: [{ type: "text", text: "half a reply" }],
			api: "faux",
			provider: "faux",
			model: "faux-1",
			usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { total: 0 } },
			stopReason: "stop",
			timestamp: 0,
		};
		// What a relay sends a client that joins mid-run, right after its first whole get_entries.
		const inFlight = [
			{ type: "agent_start" },
			{ type: "turn_start" },
			{ type: "tool_execution_start", toolCallId: "call-1", toolName: "bash", args: { command: "make" } },
			{
				type: "tool_execution_update",
				toolCallId: "call-1",
				toolName: "bash",
				args: { command: "make" },
				partialResult: { content: [{ type: "text", text: "building 3 of 9" }] },
			},
			{ type: "message_start", message: partial },
		];
		const peer = await scriptedPeer(
			(command) => {
				const reads = attachReads(command);
				if (command.type === "get_state" && reads) return { data: { ...(reads.data as Rec), isStreaming: true } };
				return reads;
			},
			(command) => (command.type === "get_entries" && command.since === undefined ? inFlight : []),
		);
		client.starts = 0;
		const { host, session, events } = await attachClient(await connectRemote({ socket: peer.path }, clientDir), {
			subscribe: false,
		});
		// Arrived before anyone subscribed: kept for the first subscriber, not told to no one.
		await new Promise((done) => setTimeout(done, 200));
		expect(session.isStreaming).toBe(true);
		session.subscribe((event) => void events.push(event));
		// Not within subscribe's own task, where the interactive mode draws the snapshot.
		expect(events).toEqual([]);
		await until(() => events.length === 4);
		expect(events.map((event) => event.type)).toEqual([
			"turn_start",
			"tool_execution_start",
			"tool_execution_update",
			"message_start",
		]);
		expect(events[2].partialResult.content[0].text).toBe("building 3 of 9");
		expect(events[3].message.content[0].text).toBe("half a reply");
		// The run's start, whose entries the snapshot drew, reaches the client's extensions alone.
		await until(() => client.starts === 1);
		await host.dispose();
		await peer.close();
	}, 30_000);

	test("an entry the session wrote before the client heard of it waits for its own event: the mirror holds what its listeners were told of, no more", async () => {
		const usage = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { total: 0 } };
		const user = { role: "user", content: [{ type: "text", text: "ping" }], timestamp: 1000 };
		const context = { role: "custom", customType: "context", content: "what the session knows", display: false };
		const reply = {
			role: "assistant",
			content: [{ type: "text", text: "pong" }],
			api: "faux",
			provider: "faux",
			model: "faux-1",
			usage,
			stopReason: "stop",
			timestamp: 1001,
		};
		const entry = (id: string, parentId: string | null, rest: Rec) =>
			({ id, parentId, timestamp: new Date(0).toISOString(), ...rest }) as SessionEntry;
		// What the session has written by the time it answers the client's first look after the
		// prompt: an extension's entry, the message, the context message, and already the reply.
		const written = [
			entry("x1", null, { type: "custom", customType: "routed", data: {} }),
			entry("u1", "x1", { type: "message", message: user }),
			entry("c1", "u1", {
				type: "custom_message",
				customType: "context",
				content: context.content,
				display: false,
			}),
			entry("a1", "c1", { type: "message", message: reply }),
		];
		let prompted = false;
		const since = (id: string | undefined) => {
			const all = prompted ? written : [];
			const from = id === undefined ? 0 : all.findIndex((e) => e.id === id) + 1;
			return { entries: all.slice(from), leafId: all.at(-1)?.id ?? null };
		};
		const run = [
			{ type: "entry_appended", entry: written[0] },
			{ type: "agent_start" },
			{ type: "turn_start" },
			{ type: "message_start", message: user },
			{ type: "message_end", message: user },
			{ type: "message_start", message: context },
			{ type: "message_end", message: context },
			{ type: "message_start", message: { ...reply, content: [] } },
			{
				type: "message_update",
				message: reply,
				assistantMessageEvent: { type: "text_start", contentIndex: 0 },
			},
			{
				type: "message_update",
				message: reply,
				assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "pong" },
			},
			{ type: "message_end", message: reply },
			{ type: "turn_end", message: reply, toolResults: [] },
			{ type: "agent_end", messages: [user, reply] },
			{ type: "agent_settled" },
		];
		const peer = await scriptedPeer(
			(command) => {
				if (command.type === "get_entries") return { data: since(command.since) };
				if (command.type === "prompt") {
					prompted = true;
					return { data: { disposition: "started" } };
				}
				return attachReads(command);
			},
			(command) => (command.type === "prompt" ? run : []),
		);
		const { host, session } = await attachClient(await connectRemote({ socket: peer.path }, clientDir), {
			subscribe: false,
		});
		// What the mirror held as each event reached a listener, and its leaf.
		const heard: string[] = [];
		session.subscribe((event) => {
			const role = (event as { message?: { role?: string } }).message?.role;
			const ids = session.sessionManager.getEntries().map((e) => e.id);
			heard.push(`${event.type}${role ? `:${role}` : ""} [${ids.join(" ")}] ${session.sessionManager.getLeafId()}`);
		});
		await session.prompt("ping");
		expect(heard).toEqual([
			"entry_appended [x1] x1",
			"agent_start [x1] x1",
			"turn_start [x1] x1",
			"message_start:user [x1] x1",
			"message_end:user [x1] x1",
			"message_start:custom [x1 u1] u1",
			"message_end:custom [x1 u1] u1",
			"message_start:assistant [x1 u1 c1] c1",
			"message_update:assistant [x1 u1 c1] c1",
			"message_update:assistant [x1 u1 c1] c1",
			"message_end:assistant [x1 u1 c1] c1",
			"turn_end:assistant [x1 u1 c1 a1] a1",
			"agent_end [x1 u1 c1 a1] a1",
			"agent_settled [x1 u1 c1 a1] a1",
		]);
		await host.dispose();
		await peer.close();
	}, 30_000);

	test("a client's extensions hear a run as the session's do: each message's start, its updates on the client's snapshot, its end once the mirror has its entry, a tool's progress, and the turns counted; what a message_end handler returns changes nothing", async () => {
		const usage = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { total: 0 } };
		const reply = { api: "faux", provider: "faux", model: "faux-1", usage };
		const user = { role: "user", content: [{ type: "text", text: "look it up" }], timestamp: 2000 };
		const call = { type: "toolCall", id: "call-1", name: "lookup", arguments: { q: "x" } };
		const asking = {
			role: "assistant",
			content: [{ type: "text", text: "Looking." }, call],
			...reply,
			stopReason: "toolUse",
			timestamp: 2001,
		};
		const found = { content: [{ type: "text", text: "found" }], details: {} };
		const result = {
			role: "toolResult",
			toolCallId: "call-1",
			toolName: "lookup",
			content: found.content,
			isError: false,
			timestamp: 2002,
		};
		const answer = {
			role: "assistant",
			content: [{ type: "text", text: "Found it." }],
			...reply,
			stopReason: "stop",
			timestamp: 2003,
		};
		const entry = (id: string, parentId: string | null, message: Rec) =>
			({ id, parentId, timestamp: new Date(0).toISOString(), type: "message", message }) as SessionEntry;
		// All of them written by the time the client first looks, as a session that's ahead of what it has said.
		const written = [
			entry("u1", null, user),
			entry("a1", "u1", asking),
			entry("t1", "a1", result),
			entry("a2", "t1", answer),
		];
		let prompted = false;
		const since = (id: string | undefined) => {
			const all = prompted ? written : [];
			const from = id === undefined ? 0 : all.findIndex((e) => e.id === id) + 1;
			return { entries: all.slice(from), leafId: all.at(-1)?.id ?? null };
		};
		// What RPC sends of the run: its deltas without the snapshot, a toolcall_start with the call's id and name.
		const update = (assistantMessageEvent: Rec) => ({ type: "message_update", usage, assistantMessageEvent });
		const run = [
			{ type: "agent_start" },
			{ type: "turn_start" },
			{ type: "message_start", message: user },
			{ type: "message_end", message: user },
			{ type: "message_start", message: { ...asking, content: [] } },
			update({ type: "text_start", contentIndex: 0 }),
			update({ type: "text_delta", contentIndex: 0, delta: "Looking." }),
			update({ type: "text_end", contentIndex: 0, content: "Looking." }),
			update({ type: "toolcall_start", contentIndex: 1, id: "call-1", toolName: "lookup" }),
			update({ type: "toolcall_delta", contentIndex: 1, delta: '{"q":"x"}' }),
			update({ type: "toolcall_end", contentIndex: 1, toolCall: call }),
			{ type: "message_end", message: asking },
			{ type: "tool_execution_start", toolCallId: "call-1", toolName: "lookup", args: { q: "x" } },
			{
				type: "tool_execution_update",
				toolCallId: "call-1",
				toolName: "lookup",
				args: { q: "x" },
				partialResult: { content: [{ type: "text", text: "half" }] },
			},
			{
				type: "tool_execution_end",
				toolCallId: "call-1",
				toolName: "lookup",
				result: found,
				isError: false,
				durationMs: 5,
			},
			{ type: "message_start", message: result },
			{ type: "message_end", message: result },
			{ type: "turn_end", message: asking, toolResults: [result] },
			{ type: "turn_start" },
			{ type: "message_start", message: { ...answer, content: [] } },
			update({ type: "text_start", contentIndex: 0 }),
			update({ type: "text_delta", contentIndex: 0, delta: "Found it." }),
			{ type: "message_end", message: answer },
			{ type: "turn_end", message: answer, toolResults: [] },
			{ type: "agent_end", messages: [user, asking, result, answer], willRetry: false },
			{ type: "agent_settled", aborted: false },
		];
		const peer = await scriptedPeer(
			(command) => {
				if (command.type === "get_entries") return { data: since(command.since) };
				if (command.type === "prompt") {
					prompted = true;
					return { data: { disposition: "started" } };
				}
				return attachReads(command);
			},
			(command) => (command.type === "prompt" ? run : []),
		);
		const { host, session, events } = await attachClient(await connectRemote({ socket: peer.path }, clientDir));
		client.heard.length = 0;
		await session.prompt("look it up");
		await until(() => client.heard.some(({ event }) => event.type === "agent_settled"));
		const heard = client.heard;
		const role = (event: Rec) => (event.message?.role ? `:${event.message.role}` : "");
		expect(heard.map(({ event, entries }) => `${event.type}${role(event)} [${entries.join(" ")}]`)).toEqual([
			"agent_start []",
			"turn_start []",
			"message_start:user []",
			// A message's end once the mirror has its entry.
			"message_end:user [u1]",
			"message_start:assistant [u1]",
			...Array(6).fill("message_update:assistant [u1]"),
			"message_end:assistant [u1 a1]",
			"tool_execution_start [u1 a1]",
			"tool_execution_update [u1 a1]",
			"tool_execution_end [u1 a1]",
			"message_start:toolResult [u1 a1]",
			"message_end:toolResult [u1 a1 t1]",
			"turn_start [u1 a1 t1]",
			"message_start:assistant [u1 a1 t1]",
			"message_update:assistant [u1 a1 t1]",
			"message_update:assistant [u1 a1 t1]",
			"message_end:assistant [u1 a1 t1 a2]",
			"agent_end [u1 a1 t1 a2]",
			"agent_settled [u1 a1 t1 a2]",
		]);
		// In the order the listeners heard them, but for turn_end, a boundary of the session's.
		const told = new Set<string>(HEARD);
		expect(heard.map(({ event }) => event.type)).toEqual(
			events.map((event) => event.type).filter((type) => told.has(type)),
		);
		// Each as the session builds it for its extensions: the turn's index, an update with the
		// client's snapshot as its message and as the delta's partial, the delta without what RPC adds.
		const of = (type: string) => heard.filter(({ event }) => event.type === type).map(({ event }) => event);
		expect(of("turn_start").map((event) => [Object.keys(event).sort(), event.turnIndex])).toEqual([
			[["timestamp", "turnIndex", "type"], 0],
			[["timestamp", "turnIndex", "type"], 1],
		]);
		const updates = of("message_update");
		for (const event of updates) {
			expect(Object.keys(event).sort()).toEqual(["assistantMessageEvent", "message", "type"]);
			expect(event.assistantMessageEvent.partial).toEqual(event.message);
		}
		expect(Object.keys(updates[3].assistantMessageEvent).sort()).toEqual(["contentIndex", "partial", "type"]);
		expect(updates[1].message.content).toEqual([{ type: "text", text: "Looking." }]);
		expect(updates[4].message.content[1]).toEqual({ ...call, arguments: { q: "x" } });
		expect(updates[5].message.content).toEqual(asking.content);
		expect(of("tool_execution_update")[0]).toEqual({
			type: "tool_execution_update",
			toolCallId: "call-1",
			toolName: "lookup",
			args: { q: "x" },
			partialResult: { content: [{ type: "text", text: "half" }] },
		});
		expect(of("tool_execution_end")[0]).toEqual({
			type: "tool_execution_end",
			toolCallId: "call-1",
			toolName: "lookup",
			result: found,
			isError: false,
			durationMs: 5,
		});
		// The message_end handler before the one that wrote these down returned a replacement: each
		// heard the session's message, and the listeners and the mirror have it too.
		expect(of("message_end").map((event) => event.message)).toEqual([user, asking, result, answer]);
		expect(events.filter((event) => event.type === "message_end").map((event) => event.message)).toEqual([
			user,
			asking,
			result,
			answer,
		]);
		expect(
			session.sessionManager.getEntries().map((e) => (e as Extract<SessionEntry, { type: "message" }>).message),
		).toEqual([user, asking, result, answer]);
		// And the client sent the session nothing of it: only the prompt, and its reads.
		expect(peer.received.map((command) => command.type).filter((type) => !type.startsWith("get_"))).toEqual([
			"prompt",
		]);
		await host.dispose();
		await peer.close();
	}, 30_000);

	test("a client's extensions hear the session's name, thinking level, and compaction, a /tree move made here, and the session waiting on a dialog, as the session's do", async () => {
		const at = new Date(0).toISOString();
		const user = { role: "user", content: [{ type: "text", text: "hi" }], timestamp: 3000 };
		const written: SessionEntry[] = [
			{ id: "u1", parentId: null, timestamp: at, type: "message", message: user } as SessionEntry,
		];
		let leaf: string | null = "u1";
		const write = (entry: Rec) => {
			written.push(entry as SessionEntry);
			leaf = entry.id;
		};
		const since = (id: string | undefined) => {
			const from = id === undefined ? 0 : written.findIndex((e) => e.id === id) + 1;
			return { entries: written.slice(from), leafId: leaf };
		};
		const compacted = { summary: "so far", firstKeptEntryId: "u1", tokensBefore: 100 };
		const peer = await scriptedPeer(
			(command) => {
				switch (command.type) {
					case "get_entries":
						return { data: since(command.since) };
					case "set_session_name":
						write({ id: "s1", parentId: leaf, timestamp: at, type: "session_info", name: command.name });
						return { data: undefined };
					case "set_thinking_level":
					case "abort":
						return { data: undefined };
					case "compact":
						if (command.customInstructions === "fail") return { error: "Compaction failed" };
						write({ id: "c1", parentId: leaf, timestamp: at, type: "compaction", ...compacted, fromHook: true });
						return { data: compacted };
					case "navigate_tree":
						write({
							id: "b1",
							parentId: command.targetId,
							timestamp: at,
							type: "branch_summary",
							fromId: "c1",
							summary: "the other branch",
							fromHook: false,
						});
						return { data: { cancelled: false } };
				}
				return attachReads(command);
			},
			(command) => {
				switch (command.type) {
					case "set_session_name":
						return [{ type: "session_info_changed", name: command.name }];
					case "set_thinking_level":
						// The session's level changes, then again, as by another client.
						return [
							{ type: "thinking_level_changed", level: command.level },
							{ type: "thinking_level_changed", level: "low" },
						];
					case "compact":
						return command.customInstructions === "fail"
							? [
									{ type: "compaction_start", reason: "manual" },
									{
										type: "compaction_end",
										reason: "manual",
										result: undefined,
										aborted: false,
										willRetry: false,
										errorMessage: "Compaction failed",
									},
								]
							: [
									{ type: "compaction_start", reason: "manual" },
									{
										type: "compaction_end",
										reason: "manual",
										result: compacted,
										aborted: false,
										willRetry: false,
									},
								];
					case "abort":
						return [
							{
								type: "extension_ui_request",
								id: "ask-1",
								method: "select",
								title: "Which one?",
								options: ["this", "that"],
							},
						];
				}
				return [];
			},
		);
		const { host, session } = await attachClient(await connectRemote({ socket: peer.path }, clientDir), {
			ui: { select: async () => "that" },
		});
		client.heard.length = 0;
		const seen = () => client.heard.map(({ event, entries }) => ({ event, entries }));

		session.setSessionName("renamed");
		await until(() => client.heard.length === 1);
		expect(seen()).toEqual([{ event: { type: "session_info_changed", name: "renamed" }, entries: ["u1", "s1"] }]);

		client.heard.length = 0;
		session.setThinkingLevel("high");
		await until(() => client.heard.length === 2);
		expect(seen().map(({ event }) => event)).toEqual([
			{ type: "thinking_level_select", level: "high", previousLevel: "off" },
			{ type: "thinking_level_select", level: "low", previousLevel: "high" },
		]);

		client.heard.length = 0;
		await session.compact();
		await until(() => client.heard.length === 1);
		const [compaction] = seen();
		expect(compaction.event).toEqual({
			type: "session_compact",
			compactionEntry: { id: "c1", parentId: "s1", timestamp: at, type: "compaction", ...compacted, fromHook: true },
			fromExtension: true,
			reason: "manual",
			willRetry: false,
		});
		expect(compaction.entries).toEqual(["u1", "s1", "c1"]);
		// One that failed: the session's extensions hear session_compact_failed, which RPC can't make whole.
		client.heard.length = 0;
		await session.compact("fail").catch(() => {});
		await until(
			() => !session.isCompacting && peer.received.some((command) => command.customInstructions === "fail"),
		);
		await new Promise((done) => setTimeout(done, 200));
		expect(client.heard).toEqual([]);

		// A /tree move made here, heard before navigateTree returns, with the branch's summary it wrote.
		client.heard.length = 0;
		await session.navigateTree("u1", { summarize: true });
		expect(seen()).toEqual([
			{
				event: {
					type: "session_tree",
					newLeafId: "b1",
					oldLeafId: "c1",
					summaryEntry: written.at(-1),
					fromExtension: false,
				},
				entries: ["u1", "s1", "c1", "b1"],
			},
		]);

		// A dialog of the session's, drawn here by pi: the client's extensions hear it waiting on the user.
		client.heard.length = 0;
		await session.abort();
		await until(() => peer.received.some((command) => command.type === "extension_ui_response"));
		await until(() => client.heard.length === 2);
		expect(seen().map(({ event }) => event)).toEqual([
			{ type: "ui_prompt_start", reason: "ui_prompt", kind: "select", title: "Which one?" },
			{ type: "ui_prompt_end", reason: "ui_prompt", kind: "select", title: "Which one?" },
		]);
		expect(peer.received.find((command) => command.type === "extension_ui_response")).toMatchObject({
			id: "ask-1",
			value: "that",
		});
		await host.dispose();
		await peer.close();
	}, 30_000);

	test("compaction is cancelled alone, and a session without abort_compaction gets abort", async () => {
		for (const refuses of [false, true]) {
			const peer = await scriptedPeer((command) =>
				command.type === "abort_compaction" && refuses
					? { error: "Unknown command: abort_compaction" }
					: (attachReads(command) ?? { data: undefined }),
			);
			const { host, session } = await attachClient(await connectRemote({ socket: peer.path }, clientDir));
			// The scripted session's directory is its own, wherever this process is.
			expect(session.sessionManager.getCwd()).toBe("/srv/elsewhere");
			session.abortCompaction();
			await until(() => peer.received.some((command) => command.type === (refuses ? "abort" : "abort_compaction")));
			expect(peer.received.some((command) => command.type === "abort")).toBe(refuses);
			await host.dispose();
			await peer.close();
		}
	}, 30_000);

	test("a relay that refuses /new is said so, and the client carries on", async () => {
		const peer = await scriptedPeer(
			(command) =>
				attachReads(command) ??
				(command.type === "new_session" ? { error: "the relay doesn't carry new_session records" } : undefined),
		);
		const { host } = await attachClient(await connectRemote({ socket: peer.path }, clientDir));
		client.notices.length = 0;
		expect(await host.newSession()).toEqual({ cancelled: true });
		expect(client.notices).toEqual(["the relay doesn't carry new_session records"]);
		await host.dispose();
		await peer.close();
	}, 30_000);
});

describe("client mode through the session relay", () => {
	test("two clients on one session: one that attaches mid-reply draws it as it streams, a dialog answered in one closes in the other, and each hears its own responses", async () => {
		const approve = join(root, "examples", "client-mode", "approve.ts");
		const held = spawnSession(`${sessionCommand} -e ${q(approve)}`);
		const relay = new SessionRelay();
		relay.use(held);
		const path = join(scratch, "relay.sock");
		const server = createServer((socket) => void relay.attach(socket));
		await new Promise<void>((done) => server.listen(path, done));
		const asked: string[] = [];
		// The first client leaves the dialog open until it's closed for it; the second allows it.
		const first = await attachClient(await connectRemote({ socket: path }, clientDir), {
			ui: {
				select: (title, _options, opts) => {
					asked.push(`first: ${title}`);
					return new Promise((done) => opts?.signal?.addEventListener("abort", () => done(undefined)));
				},
			},
		});
		try {
			client.notices.length = 0;
			// A prompt returns once its run has ended, so the run goes on while the second client attaches.
			const long = first.session.prompt("a long one");
			const assistantUpdate = (event: Rec) => event.type === "message_update" && event.message?.role === "assistant";
			await until(() => first.events.some(assistantUpdate), 30_000);

			const second = await attachClient(await connectRemote({ socket: path }, clientDir), {
				ui: {
					select: async (title) => {
						asked.push(`second: ${title}`);
						return "Allow";
					},
				},
			});
			try {
				// It joined mid-reply: the reply's start and its text so far, then the rest live.
				await until(() => second.events.some((event) => event.type === "agent_end"), 30_000);
				const types = second.events.map((event) => event.type);
				expect(types.indexOf("message_start")).toBeGreaterThanOrEqual(0);
				expect(types.indexOf("message_update")).toBeGreaterThan(types.indexOf("message_start"));
				const ended = second.events.find(
					(event) => event.type === "message_end" && event.message?.role === "assistant",
				);
				expect(JSON.stringify(ended?.message.content)).toContain("12. The session streams");
				await long;
				expect(first.events.filter((event) => event.type === "agent_end")).toHaveLength(1);

				const note = second.session.prompt("send a note");
				await until(() => asked.length === 2, 30_000);
				expect(asked.sort()).toEqual([
					expect.stringMatching(/^first: Allow send_note to /),
					expect.stringMatching(/^second: Allow send_note to /),
				]);
				await until(() => client.notices.includes("The question was answered in another client."), 30_000);
				await until(
					() =>
						second.events.some(
							(event) =>
								event.type === "tool_execution_end" && JSON.stringify(event.result).includes("Sent to team."),
						),
					30_000,
				);
				await note;
				await until(() => first.events.filter((event) => event.type === "agent_end").length === 2, 30_000);
			} finally {
				await second.host.dispose();
			}
		} finally {
			await first.host.dispose();
			relay.close();
			await new Promise<void>((done) => server.close(() => done()));
			await held.close();
		}
	}, 90_000);
});

describe("a client that can't start", () => {
	test("says where it looked and what came back, in one plain line", async () => {
		const missing = join(scratch, "nothing.sock");
		await expect(connectRemote({ socket: missing }, clientDir)).rejects.toThrow(
			new ClientModeError(`Client mode couldn't open the session at ${missing}: there's no socket there.`),
		);
		await expect(connectRemote({ command: "exit 3" }, clientDir)).rejects.toThrow(
			"Client mode couldn't open the session `exit 3` runs: the session exited (code 3).",
		);
		const refusing = await scriptedPeer(() => ({ error: "the relay won't open that session to a client" }));
		await expect(connectRemote({ socket: refusing.path }, clientDir)).rejects.toThrow(
			`Client mode couldn't open the session at ${refusing.path}: the relay won't open that session to a client.`,
		);
		await refusing.close();
	}, 30_000);

	test("pi --client ends with that line and exit 1, not a stack trace", () => {
		const run = spawnSync(process.execPath, ["--import", resolverUrl, cliPath, "--client", "exit 3"], {
			cwd: clientDir,
			env: { ...process.env, PI_CODING_AGENT_DIR: join(scratch, "client-agent"), PI_OFFLINE: "1" },
			encoding: "utf8",
			timeout: 30_000,
		});
		expect(run.status).toBe(1);
		expect(run.stderr).toContain("Client mode couldn't open the session `exit 3` runs: the session exited (code 3).");
		expect(run.stderr).not.toMatch(/^\s+at /m);
	}, 40_000);
});

describe("the interactive mode in client mode", () => {
	test("asks about the client's own project, where its resources come from, not the session's directory", () => {
		// The package-update check runs git in a project's installed packages, and /trust saves a
		// decision for a directory: in client mode the session's directory is the session's, so these
		// read the runtime's cwd, which plain pi rebuilds for each session's.
		const source = readFileSync(join(root, "src", "modes", "interactive", "interactive-mode.ts"), "utf8");
		const body = (name: string) => {
			const start = source.search(new RegExp(`\\tprivate (async )?${name}\\(`));
			expect(start, name).toBeGreaterThan(0);
			return source.slice(start, source.indexOf("\n\t}\n", start));
		};
		for (const name of [
			"checkForPackageUpdates",
			"renderProjectTrustWarningIfNeeded",
			"maybeSaveImplicitProjectTrustAfterReload",
			"showTrustSelector",
		]) {
			expect(body(name), name).toContain("this.runtimeHost.services.cwd");
			expect(body(name), name).not.toContain("sessionManager.getCwd()");
		}
	});
});

/** util-linux's script, which gives pi's TUI a pseudo-terminal (Node has none of its own); without it, the case is skipped. */
const pty =
	process.platform === "linux" &&
	(spawnSync("script", ["--version"], { encoding: "utf8" }).stdout ?? "").includes("util-linux");
/** A terminal's output as text, without its control sequences. */
const plain = (raw: string) =>
	raw
		.replace(/\u001b\[[0-?]*[ -/]*[@-~]/g, "")
		.replace(/\u001b[\]P_^][\s\S]*?(\u0007|\u001b\\)/g, "")
		.replace(/\u001b[()][0-9A-Za-z]/g, "")
		.replace(/\u001b[=>78]/g, "");

describe("pi --client in a terminal", () => {
	test.skipIf(!pty)(
		"starts with no word of models of its own, lists the session's in /model, and the one chosen there answers the next prompt",
		async () => {
			// The client's own agent dir has no credentials or models, as a client's is meant to.
			const agent = join(scratch, "terminal-agent");
			mkdirSync(agent, { recursive: true });
			const command = [
				process.execPath,
				"--import",
				resolverUrl,
				cliPath,
				"--client",
				sessionCommand,
				"--no-extensions",
				"--no-skills",
				"--no-prompt-templates",
				"--no-themes",
				"--no-context-files",
				"--offline",
			]
				.map(q)
				.join(" ");
			const child = spawn("script", ["-qfec", `stty cols 120 rows 40; exec ${command}`, "/dev/null"], {
				cwd: clientDir,
				env: { ...process.env, PI_CODING_AGENT_DIR: agent, PI_OFFLINE: "1", TERM: "xterm-256color" },
				stdio: ["pipe", "pipe", "pipe"],
				detached: true,
			});
			let raw = "";
			child.stdout.on("data", (data) => {
				raw += data;
			});
			child.stderr.on("data", (data) => {
				raw += data;
			});
			const exited = new Promise<void>((done) => child.on("exit", () => done()));
			const shown = () => plain(raw);
			const pause = (ms: number) => new Promise((done) => setTimeout(done, ms));
			try {
				// The footer names the session's model once the client has drawn the session, and the
				// startup's warnings have been drawn by the time it takes input.
				await until(() => shown().includes("faux-1"), 30_000);
				await pause(1500);
				expect(shown()).not.toContain("No models available");
				// /model's selector (Ctrl+L) lists the session's models; its search picks one, Enter chooses it.
				child.stdin.write("\x0c");
				await until(() => shown().includes("faux-3"), 15_000);
				child.stdin.write("faux-3");
				await pause(300);
				child.stdin.write("\r");
				await until(() => shown().includes("Model: faux-3"), 15_000);
				child.stdin.write("which model?");
				await pause(300);
				child.stdin.write("\r");
				await until(() => shown().includes("from faux-3"), 30_000);
				expect(shown()).not.toContain("No models available");
				// Ctrl+D leaves, and the session ends with the client.
				child.stdin.write("\x04");
				await Promise.race([exited, pause(15_000)]);
			} finally {
				try {
					process.kill(-(child.pid as number), "SIGKILL");
				} catch {
					// Gone already.
				}
			}
		},
		90_000,
	);
});
