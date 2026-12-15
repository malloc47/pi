/**
 * Client mode: pi's interactive mode on a session that runs in another process, such as inside a
 * sandbox. RemoteAgentSession stands where InteractiveMode expects an AgentSession:
 * - it mirrors the session's state (get_state), entries (get_entries), and events, rebuilding the
 *   streamed assistant message from RPC's deltas. It follows the events once the interactive mode
 *   has subscribed and drawn the snapshot, so what comes after the snapshot (a relay's replay of
 *   what's in flight for a client that joins mid-run: a running tool's progress, the message being
 *   streamed, the working indicator) reaches it, in order, after the entries it follows. An entry an
 *   event announces is mirrored with that event, not before, though the session wrote it sooner;
 * - the client's extensions hear the session's events as the session's own extensions do, built
 *   the same way and in order, but only to observe: the session has already acted on its own
 *   extensions' answers;
 * - it forwards what the user does (prompt, steer, abort, model and thinking changes), the
 *   client's extensions hearing what's typed first (the input event) and the model it chose
 *   (model_select), as they would in the session;
 * - it draws the session's dialogs, offering each to the client's extensions first
 *   (remote_ui_request), so an extension's client half can draw a custom component for it.
 * What's the client's own (settings, themes, keybindings, the client's extensions with their
 * renderers, commands, and widgets) comes from a local AgentSession that never runs the agent, on
 * the mirror's session manager. What's the session's (its directory, context files, skills,
 * prompts, commands, and models, and its tree) is the session's, read over RPC: the client lists
 * and completes them, and what acts on them runs there.
 */

import { dirname } from "node:path";
import type { AgentMessage, AgentState, ThinkingLevel } from "@earendil-works/pi-agent-core";
import {
	type AssistantMessage,
	contentText,
	type ImageContent,
	type Model,
	type ModelsRefreshResult,
	parseStreamingJson,
	type TextContent,
	type ThinkingContent,
	type ToolCall,
} from "@earendil-works/pi-ai";
import type {
	AgentSession,
	AgentSessionEvent,
	AgentSessionEventListener,
	ExtensionBindings,
	ModelCycleResult,
	PromptDisposition,
	PromptOptions,
	SessionStats,
} from "../../core/agent-session.ts";
import type { AgentSessionRuntime } from "../../core/agent-session-runtime.ts";
import type {
	ExtensionEvent,
	ExtensionRunner,
	ExtensionUIContext,
	InputSource,
	ResolvedCommand,
} from "../../core/extensions/index.ts";
import type { ModelRuntime } from "../../core/model-runtime.ts";
import { expandPromptTemplate, type PromptTemplate } from "../../core/prompt-templates.ts";
import type { ResourceLoader } from "../../core/resource-loader.ts";
import { type BranchSummaryEntry, type SessionEntry, SessionManager } from "../../core/session-manager.ts";
import type { Skill } from "../../core/skills.ts";
import { BUILTIN_SLASH_COMMANDS, type SlashCommandInfo } from "../../core/slash-commands.ts";
import type { RpcContextFiles, RpcExtensionUIRequest, RpcSessionState, RpcSlashCommand } from "../rpc/rpc-types.ts";
import { RpcConnection } from "./rpc-connection.ts";

type Rec = Record<string, any>;

/** The client's first look at the session: enough to build the mirror's session manager. */
export interface RemoteTarget {
	connection: RpcConnection;
	sessionManager: SessionManager;
}

/**
 * Connects to the session and makes the (empty) session manager the local runtime will mirror into.
 * It's made in this process's `cwd`, so the client's own resources load from here, never from the
 * session's directory; it takes the session's directory once the runtime is built (`attach`).
 * A session that can't be reached, ends before it answers, or refuses fails with one plain line.
 */
export async function connectRemote(
	options: { command?: string; socket?: string },
	cwd: string,
): Promise<RemoteTarget> {
	let connection: RpcConnection | undefined;
	try {
		connection = options.socket
			? await RpcConnection.socket(options.socket)
			: RpcConnection.spawn(options.command!, cwd);
		const state = await connection.request<RpcSessionState>({ type: "get_state" });
		return { connection, sessionManager: SessionManager.inMemory(cwd, { id: state.sessionId }) };
	} catch (error) {
		await connection?.dispose().catch(() => {});
		throw new ClientModeError(startFailure(options, error));
	}
}

/** A client that couldn't start on its session; its message is meant to be shown as it is, alone. */
export class ClientModeError extends Error {
	override name = "ClientModeError";
}

const SOCKET_ERRORS: Record<string, string> = {
	ENOENT: "there's no socket there",
	ECONNREFUSED: "nothing is listening there",
	EACCES: "permission to connect was denied",
	ENOTSOCK: "that isn't a socket",
};

/** What a failure to start says: where the client looked, and what came back. */
function startFailure(options: { command?: string; socket?: string }, error: unknown): string {
	const code = (error as NodeJS.ErrnoException | undefined)?.code;
	if (options.socket) {
		const why = (code && SOCKET_ERRORS[code]) ?? (error instanceof Error ? error.message : String(error));
		return `Client mode couldn't open the session at ${options.socket}: ${why}.`;
	}
	const why = error instanceof Error ? error.message : String(error);
	return `Client mode couldn't open the session \`${options.command}\` runs: ${why}.`;
}

const notCarried = (what: string) => new Error(`${what} isn't carried to the session in client mode`);

/**
 * What client mode refuses, and why, said where the user asked for it. The interactive mode's
 * selectors for these work on files in this process, which in a client aren't the session's.
 */
const REFUSED = {
	resume:
		"/resume isn't carried in client mode: its list, and its rename and delete, are files on this side, not the session's. Start a client on the session you want.",
	import:
		"/import isn't carried in client mode: the file is on this side, and the client sends the session no files. Import it in the session's own pi.",
	setup: "Client mode can't run a new session's setup or callback here: the new session is the session's.",
} as const;

/** A nested call's parent (a call another tool made), on its tool events, as the session's extensions hear it. */
function nested(event: Rec): { parentToolCallId?: string } {
	return event.parentToolCallId === undefined ? {} : { parentToolCallId: event.parentToolCallId };
}

/** Finds the entry the session writes for a message at its message_end: a custom message's, or another's by its role and time. */
function writtenFor(message: Rec): (entry: SessionEntry) => boolean {
	if (message.role === "custom") {
		const content = JSON.stringify(message.content);
		return (entry) =>
			entry.type === "custom_message" &&
			entry.customType === message.customType &&
			JSON.stringify(entry.content) === content;
	}
	return (entry) =>
		entry.type === "message" && entry.message.role === message.role && entry.message.timestamp === message.timestamp;
}

/** The text of a user message, as the session's fork selector shows it. */
function messageText(content: unknown): string {
	return typeof content === "string" ? content : contentText(content as never, "");
}

export class RemoteAgentSession {
	private state_!: RpcSessionState;
	private steering: readonly string[] = [];
	private followUps: readonly string[] = [];
	private retry = 0;
	private stats: SessionStats | undefined;
	private levels: ThinkingLevel[] = [];
	/** The session's commands (its extensions', templates, and skills, from get_commands), and their names. */
	private commands: RpcSlashCommand[] = [];
	private sessionCommands = new Set<string>();
	/** Where the session's context came from (get_context_files): paths only. */
	private context: RpcContextFiles = { contextFiles: [], appendSystemPromptSources: [] };
	/** The session's models (get_available_models), which /model lists, and why the last look failed. */
	private models: Model<any>[] = [];
	private modelsError: string | undefined;
	private runnerView: { target: ExtensionRunner; view: ExtensionRunner } | undefined;
	private modelsView: { target: ModelRuntime; view: ModelRuntime } | undefined;
	/** The assistant message being streamed, rebuilt from deltas, and each tool call's partial JSON. */
	private streaming: AssistantMessage | undefined;
	private partialJson = new Map<number, string>();
	private readonly listeners = new Set<AgentSessionEventListener>();
	private ui: ExtensionUIContext | undefined;
	private shutdownHandler: (() => void) | undefined;
	/** Events are applied one at a time, in order, each after any catching up it needs. */
	private chain: Promise<void> = Promise.resolve();
	private lastEntryId: string | undefined;
	private settledWaiters: Array<() => void> = [];
	private bashChunk: ((chunk: string) => void) | undefined;
	/** Starts following the session's events, which wait in the connection until the first subscriber has drawn. */
	private follow: (() => void) | undefined;
	/** Whether a run was going when the client attached (a relay's replay of it starts with its agent_start). */
	private midRun = false;
	/** What the client's extensions hear, one event after another, each once the last one's handlers are done. */
	private heard: Promise<void> = Promise.resolve();
	/** The run's turns so far, counted as the session counts them for its extensions' turn_start. */
	private turnIndex = 0;
	/** The thinking level the client's extensions last heard of, the previous level of the next change. */
	private heardLevel!: ThinkingLevel;
	private readonly dialogs = new Map<string, AbortController>();
	/** Dialogs that come before the TUI has bound (a late client's waiting ones) wait for it. */
	private bound!: () => void;
	private readonly uiBound = new Promise<void>((resolve) => {
		this.bound = resolve;
	});

	private readonly connection: RpcConnection;
	private readonly local: AgentSession;

	private constructor(connection: RpcConnection, local: AgentSession) {
		this.connection = connection;
		this.local = local;
	}

	/** Takes the session's snapshot into the local runtime's mirror, then follows its events. */
	static async attach(target: RemoteTarget, local: AgentSessionRuntime): Promise<AgentSessionRuntime> {
		const remote = new RemoteAgentSession(target.connection, local.session);
		const { connection } = target;
		const [state, snapshot] = await Promise.all([
			connection.request<RpcSessionState>({ type: "get_state" }),
			// Events that came before this answer are in the snapshot; those after it are applied.
			connection.request<{ entries: SessionEntry[]; leafId: string | null }>({ type: "get_entries" }, () =>
				connection.dropQueued(),
			),
		]);
		remote.state_ = state;
		remote.heardLevel = state.thinkingLevel;
		remote.midRun = state.isStreaming;
		// The local session's own bookkeeping (its model and thinking entries) is replaced by the
		// session's, and the mirror takes the session's id and directory.
		remote.sessionManager.mirrorEntries(snapshot.entries, {
			replace: true,
			leafId: snapshot.leafId,
			session: { id: state.sessionId, cwd: state.cwd },
		});
		remote.lastEntryId = snapshot.entries.at(-1)?.id;
		// The mirror writes nothing of its own: a label set in /tree is the session's, sent there.
		remote.sessionManager.appendLabelChange = (targetId, label) => {
			void remote.setLabel(targetId, label);
			return targetId;
		};
		await remote.refresh();
		// The events after the snapshot wait in the connection until the interactive mode has drawn
		// the snapshot (subscribe): applied before, they'd move the mirror under that drawing, and be
		// told to no one, so a late client wouldn't see what was in flight until it next changed.
		remote.follow = () =>
			connection.listen({
				event: (event) => {
					remote.chain = remote.chain.then(() => remote.apply(event)).catch((error) => remote.report(error));
				},
				uiRequest: (request) => void remote.dialog(request).catch((error) => remote.report(error)),
				close: (error) => remote.ui?.notify(`Client mode: ${error.message}`, "error"),
			});
		return remote.runtime(local);
	}

	// ---------------------------------------------------------------------------------------------
	// The mirror: state, entries, events
	// ---------------------------------------------------------------------------------------------

	get sessionManager(): SessionManager {
		return this.local.sessionManager;
	}
	get model(): Model<any> | undefined {
		return this.state_.model;
	}
	get thinkingLevel(): ThinkingLevel {
		return this.state_.thinkingLevel;
	}
	get isStreaming(): boolean {
		return this.state_.isStreaming;
	}
	get isCompacting(): boolean {
		return this.state_.isCompacting;
	}
	get isIdle(): boolean {
		return !this.state_.isStreaming && !this.state_.isCompacting;
	}
	get steeringMode() {
		return this.state_.steeringMode;
	}
	get followUpMode() {
		return this.state_.followUpMode;
	}
	get autoCompactionEnabled(): boolean {
		return this.state_.autoCompactionEnabled;
	}
	get sessionFile(): string | undefined {
		return this.state_.sessionFile;
	}
	get sessionId(): string {
		return this.state_.sessionId;
	}
	get sessionName(): string | undefined {
		return this.state_.sessionName;
	}
	get pendingMessageCount(): number {
		return this.steering.length + this.followUps.length;
	}
	getSteeringMessages(): readonly string[] {
		return this.steering;
	}
	getFollowUpMessages(): readonly string[] {
		return this.followUps;
	}
	get retryAttempt(): number {
		return this.retry;
	}
	get isBashRunning(): boolean {
		return this.bashChunk !== undefined;
	}
	get messages(): AgentMessage[] {
		return this.sessionManager.buildSessionContext().messages;
	}
	get state(): AgentState {
		return {
			messages: this.messages,
			model: this.model,
			thinkingLevel: this.thinkingLevel,
			isStreaming: this.isStreaming,
			systemPrompt: "",
			tools: [],
		} as unknown as AgentState;
	}
	/** InteractiveMode reads the agent's signal and sets its transport; neither crosses. */
	get agent() {
		return { signal: undefined, state: this.state, transport: undefined };
	}
	get systemPrompt(): string {
		return "";
	}
	get cacheWarmingStatus() {
		return undefined;
	}
	get routedModel() {
		return undefined;
	}
	getSessionStats(): SessionStats {
		return (
			this.stats ??
			({
				sessionId: this.sessionId,
				sessionFile: this.sessionFile,
				userMessages: 0,
				assistantMessages: 0,
				toolCalls: 0,
				toolResults: 0,
				totalMessages: 0,
				tokens: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
				cost: 0,
			} satisfies SessionStats)
		);
	}
	getContextUsage() {
		return this.stats?.contextUsage;
	}
	getAvailableThinkingLevels(): ThinkingLevel[] {
		return this.levels;
	}
	getLastAssistantText(): string | undefined {
		const last = this.messages.findLast((message) => message.role === "assistant") as AssistantMessage | undefined;
		return last?.content.map((part) => (part.type === "text" ? part.text : "")).join("");
	}

	subscribe(listener: AgentSessionEventListener): () => void {
		this.listeners.add(listener);
		// The interactive mode subscribes, then draws the session's entries before its task ends: the
		// events follow from the next task, after that drawing.
		const follow = this.follow;
		if (follow) {
			this.follow = undefined;
			setImmediate(follow);
		}
		return () => this.listeners.delete(listener);
	}

	/**
	 * Stats, thinking levels, the session's commands, where its context came from, and its models,
	 * which RPC answers but doesn't announce. A session or relay that doesn't answer the last three
	 * (an older pi, a relay that doesn't carry them) leaves them empty: the client never lists its
	 * own instead.
	 */
	private async refresh(): Promise<void> {
		const optional = <T>(command: Rec, fallback: T) => this.connection.request<T>(command).catch(() => fallback);
		const [stats, levels, commands, context] = await Promise.all([
			this.connection.request<SessionStats>({ type: "get_session_stats" }),
			this.connection.request<{ levels: ThinkingLevel[] }>({ type: "get_available_thinking_levels" }),
			optional<{ commands: RpcSlashCommand[] }>({ type: "get_commands" }, { commands: [] }),
			optional<RpcContextFiles>({ type: "get_context_files" }, { contextFiles: [], appendSystemPromptSources: [] }),
			this.refreshModels(),
		]);
		this.stats = stats;
		this.levels = levels.levels;
		this.commands = commands.commands;
		this.sessionCommands = new Set(commands.commands.map((command) => command.name));
		this.context = context;
	}

	/** The session's models, looked at again: what a refresh of the model catalogs is in client mode. */
	private async refreshModels(): Promise<ModelsRefreshResult> {
		try {
			this.models = (
				await this.connection.request<{ models: Model<any>[] }>({ type: "get_available_models" })
			).models;
			this.modelsError = undefined;
			return { aborted: false, errors: new Map() };
		} catch (error) {
			const reason = error instanceof Error ? error : new Error(String(error));
			this.modelsError = `The session's models couldn't be listed: ${reason.message}`;
			return { aborted: false, errors: new Map([["the session", reason]]) };
		}
	}

	/** Runs `step` in turn with the events, so a catch-up after a command doesn't race theirs. */
	private inTurn<T>(step: () => Promise<T>): Promise<T> {
		const turn = this.chain.then(step);
		this.chain = turn.then(
			() => {},
			(error) => this.report(error),
		);
		return turn;
	}

	/**
	 * Takes the entries the session appended since the last look; RPC announces only some. After an
	 * event that announced an entry (`through` finds it), only as far as that entry: by the time the
	 * session answers it may have written more (a reply already in its file as the client hears of
	 * the message it answers), and those wait for their own events, so the mirror never holds what
	 * the listeners haven't been told of, and what draws from it doesn't draw it twice. When it isn't
	 * there (an entry the session didn't write), or the session had to be read whole, all of them.
	 * Returns the entries it took.
	 */
	private async catchUp(through?: (entry: SessionEntry) => boolean): Promise<SessionEntry[]> {
		let result: { entries: SessionEntry[]; leafId: string | null };
		let whole = false;
		try {
			result = await this.connection.request({ type: "get_entries", since: this.lastEntryId });
		} catch {
			result = await this.connection.request({ type: "get_entries" });
			this.sessionManager.mirrorEntries([], { replace: true });
			whole = true;
		}
		let { entries, leafId } = result;
		const at = through && !whole ? entries.findIndex(through) : -1;
		if (at >= 0 && at < entries.length - 1) {
			entries = entries.slice(0, at + 1);
			// The leaf as that entry left it, not where the entries after it moved it.
			leafId = entries[at].id;
		}
		this.sessionManager.mirrorEntries(entries, { leafId });
		this.lastEntryId = entries.at(-1)?.id ?? this.lastEntryId;
		return entries;
	}

	private async apply(record: Rec): Promise<void> {
		let event = record as AgentSessionEvent;
		switch (record.type) {
			case "agent_start":
				this.state_.isStreaming = true;
				this.turnIndex = 0;
				break;
			case "agent_end":
				this.state_.isStreaming = false;
				break;
			case "turn_end":
				this.turnIndex++;
				break;
			case "queue_update":
				this.steering = record.steering;
				this.followUps = record.followUp;
				break;
			case "compaction_start":
				this.state_.isCompacting = true;
				break;
			case "compaction_end": {
				this.state_.isCompacting = false;
				const taken = await this.catchUp((entry) => entry.type === "compaction");
				// The session's extensions hear of a compaction that wrote its entry, here once the mirror has it.
				const entry = record.result ? taken.findLast((entry) => entry.type === "compaction") : undefined;
				if (entry)
					void this.observe({
						type: "session_compact",
						compactionEntry: entry,
						fromExtension: entry.fromHook ?? false,
						reason: record.reason,
						willRetry: record.willRetry,
					});
				break;
			}
			case "entry_appended":
				await this.catchUp((entry) => entry.id === record.entry?.id);
				break;
			case "auto_retry_start":
				this.retry = record.attempt;
				break;
			case "auto_retry_end":
				this.retry = 0;
				break;
			case "thinking_level_changed":
				this.state_.thinkingLevel = record.level;
				// The session's extensions hear each change of its level, whoever made it.
				if (record.level !== this.heardLevel)
					void this.observe({
						type: "thinking_level_select",
						level: record.level,
						previousLevel: this.heardLevel,
					});
				this.heardLevel = record.level;
				break;
			case "session_info_changed":
				this.state_.sessionName = record.name;
				await this.catchUp((entry) => entry.type === "session_info");
				break;
			case "bash_execution_update":
				this.bashChunk?.(record.delta);
				break;
			case "message_start":
				if (record.message.role === "assistant") {
					this.streaming = structuredClone(record.message);
					this.partialJson.clear();
					event = { ...record, message: this.snapshot() } as AgentSessionEvent;
				}
				break;
			case "message_update":
				// A client that joined mid-message with no message_start for it (a session that replays
				// nothing of what's in flight) sees it whole at its end.
				if (!this.streaming) return;
				this.applyDelta(this.streaming, record.assistantMessageEvent);
				this.streaming.usage = record.usage ?? this.streaming.usage;
				event = { ...record, message: this.snapshot() } as AgentSessionEvent;
				break;
			case "message_end":
				if (record.message.role === "assistant" && !this.streaming) {
					this.emit({ type: "message_start", message: record.message } as AgentSessionEvent);
				}
				this.streaming = undefined;
				break;
		}
		// A settled run is caught up before anyone hears of it; a message's entry, after. The
		// client's extensions hear of a message's end once the mirror has its entry, so a handler
		// reading ctx.sessionManager finds it there.
		if (record.type === "agent_settled") await this.settle();
		this.emit(event);
		if (record.type === "message_end") {
			try {
				await this.catchUp(writtenFor(record.message));
			} finally {
				void this.observe({ type: "message_end", message: record.message });
			}
		}
		if (record.type === "agent_settled") for (const resolve of this.settledWaiters.splice(0)) resolve();
	}

	private async settle(): Promise<void> {
		await this.catchUp();
		const [state, stats] = await Promise.all([
			this.connection.request<RpcSessionState>({ type: "get_state" }),
			this.connection.request<SessionStats>({ type: "get_session_stats" }),
		]);
		this.state_ = state;
		this.stats = stats;
	}

	private emit(event: AgentSessionEvent): void {
		const heard = this.heardOf(event);
		// The run going when the client attached had its entries and waiting tools drawn from the
		// snapshot, so its agent_start (a relay's replay) goes to the client's extensions alone: the
		// interactive mode would clear those tools' rows with it, and their progress would find none.
		if (this.midRun && event.type === "agent_start") {
			this.midRun = false;
			if (heard) void this.observe(heard);
			return;
		}
		if (event.type === "agent_end" || event.type === "agent_settled") this.midRun = false;
		for (const listener of this.listeners) listener(event);
		if (heard) void this.observe(heard);
	}

	/**
	 * The event the client's extensions hear for a session event the listeners hear, built as the
	 * session builds it for its own extensions (`_emitExtensionEvent`), or nothing. message_end isn't
	 * here: they hear it once the mirror has the message's entry (`apply`). So aren't the session's
	 * compaction and thinking level, which they hear as session_compact and thinking_level_select.
	 * What they never hear, and why, is in docs/client-mode.md.
	 */
	private heardOf(event: Rec): ExtensionEvent | undefined {
		switch (event.type) {
			case "agent_start":
				return { type: "agent_start" };
			case "agent_end":
				return { type: "agent_end", messages: event.messages };
			case "agent_settled":
				return { type: "agent_settled", aborted: event.aborted };
			case "turn_start":
				return { type: "turn_start", turnIndex: this.turnIndex, timestamp: Date.now() };
			case "message_start":
				return { type: "message_start", message: event.message };
			case "message_update": {
				// The client's snapshot of the streaming message, which RPC's delta leaves out (`partial`)
				// for the client to rebuild, and the delta as the session's extensions hear it, without
				// the call's id and name RPC adds to a toolcall_start in place of that snapshot.
				const { id: _id, toolName: _toolName, ...delta } = event.assistantMessageEvent;
				const wire = event.assistantMessageEvent.type === "toolcall_start" ? delta : event.assistantMessageEvent;
				return {
					type: "message_update",
					message: event.message,
					assistantMessageEvent: { ...wire, partial: event.message },
				};
			}
			case "tool_execution_start":
				return {
					type: "tool_execution_start",
					toolCallId: event.toolCallId,
					toolName: event.toolName,
					args: event.args,
					...nested(event),
				};
			case "tool_execution_update":
				return {
					type: "tool_execution_update",
					toolCallId: event.toolCallId,
					toolName: event.toolName,
					args: event.args,
					partialResult: event.partialResult,
					...nested(event),
				};
			case "tool_execution_end":
				return {
					type: "tool_execution_end",
					toolCallId: event.toolCallId,
					toolName: event.toolName,
					result: event.result,
					isError: event.isError,
					...(event.durationMs === undefined ? {} : { durationMs: event.durationMs }),
					...nested(event),
				};
			case "session_info_changed":
				return { type: "session_info_changed", name: event.name };
		}
		return undefined;
	}

	/**
	 * Tells the client's extensions of a session event, after what they heard before it, as the
	 * session's are told one event at a time. Off the events' own chain, so drawing never waits on
	 * a handler. What a handler returns (message_end's replacement message, say) is ignored: the
	 * session has already acted on its own extensions' answers.
	 */
	private observe(event: ExtensionEvent): Promise<void> {
		const told = this.heard
			.then(() => this.local.extensionRunner.emit(event as never))
			.then(
				() => {},
				(error) => this.report(error),
			);
		this.heard = told;
		return told;
	}

	private snapshot(): AssistantMessage {
		return structuredClone(this.streaming!);
	}

	private applyDelta(message: AssistantMessage, delta: Rec): void {
		const index = delta.contentIndex as number;
		const content = message.content as Array<TextContent | ThinkingContent | ToolCall>;
		switch (delta.type) {
			case "text_start":
				content[index] = { type: "text", text: "" };
				break;
			case "text_delta":
				(content[index] as TextContent).text += delta.delta;
				break;
			case "text_end":
				(content[index] as TextContent).text = delta.content;
				break;
			case "thinking_start":
				content[index] = { type: "thinking", thinking: "" };
				break;
			case "thinking_delta":
				(content[index] as ThinkingContent).thinking += delta.delta;
				break;
			case "thinking_end":
				(content[index] as ThinkingContent).thinking = delta.content;
				break;
			case "toolcall_start":
				content[index] = { type: "toolCall", id: delta.id, name: delta.toolName, arguments: {} };
				this.partialJson.set(index, "");
				break;
			case "toolcall_delta": {
				const json = (this.partialJson.get(index) ?? "") + delta.delta;
				this.partialJson.set(index, json);
				(content[index] as ToolCall).arguments = parseStreamingJson(json);
				break;
			}
			case "toolcall_end":
				content[index] = delta.toolCall;
				break;
		}
	}

	private report(error: unknown): void {
		this.ui?.notify(`Client mode: ${error instanceof Error ? error.message : String(error)}`, "error");
	}

	// ---------------------------------------------------------------------------------------------
	// What the user does, forwarded
	// ---------------------------------------------------------------------------------------------

	/** The name of the command `text` invokes (`/name args`), if it's one. */
	private commandName(text: string): string | undefined {
		return /^\/(\S+)/.exec(text)?.[1];
	}

	/**
	 * The command split: a command the session has runs in the session, even when the client has
	 * one by that name too. Otherwise a client's command runs in the client. A prompt template only
	 * the client has is expanded here, and its text goes to the session.
	 */
	private forSession(text: string): string {
		const name = this.commandName(text);
		if (!name || this.sessionCommands.has(name)) return text;
		const template = this.local.promptTemplates.find((candidate) => candidate.name === name);
		return template ? expandPromptTemplate(text, [template]) : text;
	}
	private isClientCommand(text: string): boolean {
		const name = this.commandName(text);
		return !!name && !this.sessionCommands.has(name) && !!this.local.extensionRunner.getCommand(name);
	}

	/** Whether `name` is one of the session's extension commands, which runs before any input handler, as in pi. */
	private isSessionExtensionCommand(name: string | undefined): boolean {
		return !!name && this.commands.some((command) => command.source === "extension" && command.name === name);
	}

	/**
	 * The client's extensions hear the user's input before it's sent, as they would in the
	 * session's own process, so a client half can route or rewrite what's typed: what no extension
	 * command takes goes through their `input` handlers (a template only the client has expanded
	 * first, as the session can't). One that handles it sends nothing; what they transform it into
	 * is what's sent. The session's own handlers hear it there, as RPC's input.
	 */
	private async clientInput(
		text: string,
		images: ImageContent[] | undefined,
		source: InputSource,
		streamingBehavior: "steer" | "followUp" | undefined,
	): Promise<{ text: string; images: ImageContent[] | undefined } | undefined> {
		const runner = this.local.extensionRunner;
		if (this.isSessionExtensionCommand(this.commandName(text)) || !runner.hasHandlers("input"))
			return { text, images };
		const result = await runner.emitInput(text, images, source, this.isStreaming ? streamingBehavior : undefined);
		if (result.action === "handled") return undefined;
		if (result.action === "transform") return { text: result.text, images: result.images ?? images };
		return { text, images };
	}

	async prompt(text: string, options: PromptOptions = {}): Promise<void> {
		if (this.isClientCommand(text)) return this.local.prompt(text, options);
		const input = await this.clientInput(
			this.forSession(text),
			options.images,
			options.source ?? "interactive",
			options.streamingBehavior,
		);
		if (!input) {
			options.preflightResult?.("handled");
			return;
		}
		const settled = new Promise<void>((resolve) => this.settledWaiters.push(resolve));
		const { disposition } = await this.connection.request<{ disposition: PromptDisposition }>({
			type: "prompt",
			message: input.text,
			images: input.images,
			streamingBehavior: options.streamingBehavior,
		});
		options.preflightResult?.(disposition);
		// As in the session, a prompt that started a run returns once the run has settled. One the
		// session handled (a command, or an input handler there) may have written entries that no
		// event announces, so the mirror catches up before it returns.
		if (disposition === "started") await settled;
		else if (disposition === "handled") await this.inTurn(() => this.catchUp());
	}
	async steer(text: string, images?: ImageContent[]) {
		const input = await this.clientInput(this.forSession(text), images, "interactive", "steer");
		if (!input) return "handled";
		return (await this.connection.request({ type: "steer", message: input.text, images: input.images })).disposition;
	}
	async followUp(text: string, images?: ImageContent[]) {
		const input = await this.clientInput(this.forSession(text), images, "interactive", "followUp");
		if (!input) return "handled";
		return (await this.connection.request({ type: "follow_up", message: input.text, images: input.images }))
			.disposition;
	}
	async abort(): Promise<void> {
		await this.connection.request({ type: "abort" });
	}
	clearQueue(): { steering: string[]; followUp: string[] } {
		const queued = { steering: [...this.steering], followUp: [...this.followUps] };
		void this.connection.request({ type: "clear_queue" }).catch(() => {});
		return queued;
	}
	async waitForIdle(): Promise<void> {
		if (!this.isIdle) await new Promise<void>((resolve) => this.settledWaiters.push(resolve));
	}
	async compact(customInstructions?: string) {
		return this.connection.request({ type: "compact", customInstructions });
	}
	/** Cancels the compaction alone; a session that has no abort_compaction (an older pi) gets abort. */
	abortCompaction(): void {
		void this.connection
			.request({ type: "abort_compaction" })
			.catch(() => this.abort())
			.catch(() => {});
	}
	abortRetry(): void {
		void this.connection.request({ type: "abort_retry" }).catch(() => {});
	}
	abortBranchSummary(): void {
		void this.connection.request({ type: "abort_branch_summary" }).catch((error) => this.report(error));
	}
	/**
	 * /model's choice, and an extension's pi.setModel: the session's model changes, for its next
	 * turn. Its default model is the session's settings, which a client doesn't write, so a choice
	 * made as the default is said to be the session's model alone.
	 */
	async setModel(model: Model<any>, options?: { persist?: boolean }): Promise<void> {
		const previous = this.model;
		this.state_.model = await this.connection.request({
			type: "set_model",
			provider: model.provider,
			modelId: model.id,
		});
		await this.modelChanged(previous, "set");
		if (options?.persist)
			this.ui?.notify(
				"Client mode changed the session's model, not its default: that's the session's settings, which a client doesn't write.",
				"warning",
			);
	}
	/** The model cycle (Ctrl+P, and Shift+Ctrl+P back) goes through the session's models, in its scope. */
	async cycleModel(direction: "forward" | "backward" = "forward"): Promise<ModelCycleResult | undefined> {
		const previous = this.model;
		const result = await this.connection.request<ModelCycleResult | null>({
			type: "cycle_model",
			...(direction === "backward" ? { direction } : {}),
		});
		if (!result) return undefined;
		this.state_.model = result.model;
		this.state_.thinkingLevel = result.thinkingLevel;
		await this.modelChanged(previous, "cycle");
		return result;
	}
	/**
	 * After the session's model changed: its thinking levels, which follow the model, and the
	 * client's extensions told, as the session's are (model_select), when it's another model.
	 */
	private async modelChanged(previous: Model<any> | undefined, source: "set" | "cycle"): Promise<void> {
		this.levels = (await this.connection.request({ type: "get_available_thinking_levels" })).levels;
		const model = this.model;
		if (!model || (previous?.provider === model.provider && previous.id === model.id)) return;
		await this.local.extensionRunner.emit({ type: "model_select", model, previousModel: previous, source });
	}
	setThinkingLevel(level: ThinkingLevel): void {
		this.state_.thinkingLevel = level;
		void this.connection.request({ type: "set_thinking_level", level }).catch((error) => this.report(error));
	}
	cycleThinkingLevel(): ThinkingLevel | undefined {
		if (this.levels.length === 0) return undefined;
		const next = this.levels[(this.levels.indexOf(this.thinkingLevel) + 1) % this.levels.length];
		this.setThinkingLevel(next);
		return next;
	}
	setSessionName(name: string): void {
		this.state_.sessionName = name;
		void this.connection.request({ type: "set_session_name", name }).catch((error) => this.report(error));
	}
	setSteeringMode(mode: "all" | "one-at-a-time"): void {
		this.state_.steeringMode = mode;
		void this.connection.request({ type: "set_steering_mode", mode }).catch(() => {});
	}
	setFollowUpMode(mode: "all" | "one-at-a-time"): void {
		this.state_.followUpMode = mode;
		void this.connection.request({ type: "set_follow_up_mode", mode }).catch(() => {});
	}
	setAutoCompactionEnabled(enabled: boolean): void {
		this.state_.autoCompactionEnabled = enabled;
		void this.connection.request({ type: "set_auto_compaction", enabled }).catch(() => {});
	}
	setCacheWarmingMode(): void {}
	/** `!` runs in the session, inside its sandbox, as it does in pi's own TUI there. */
	async executeBash(command: string, onChunk?: (chunk: string) => void, options?: { excludeFromContext?: boolean }) {
		this.bashChunk = onChunk ?? (() => {});
		try {
			return await this.connection.request({
				type: "bash",
				command,
				excludeFromContext: options?.excludeFromContext,
			});
		} finally {
			this.bashChunk = undefined;
		}
	}
	/** The session records its own `!` results. */
	recordBashResult(): void {}
	abortBash(): void {
		void this.connection.request({ type: "abort_bash" }).catch(() => {});
	}

	// ---------------------------------------------------------------------------------------------
	// The session's tree, worked on in the session
	// ---------------------------------------------------------------------------------------------

	/**
	 * /tree's move: the session moves its leaf (and writes the branch's summary, if asked), and the
	 * mirror catches up before the interactive mode draws the branch again. The client's extensions
	 * hear of it (session_tree) as the session's do, once the mirror has moved, before it's drawn.
	 */
	async navigateTree(
		targetId: string,
		options: { summarize?: boolean; customInstructions?: string; replaceInstructions?: boolean; label?: string } = {},
	): Promise<{ editorText?: string; cancelled: boolean; aborted?: boolean }> {
		const oldLeafId = this.sessionManager.getLeafId();
		const known = new Set(this.sessionManager.getEntries().map((entry) => entry.id));
		const result = await this.connection.request<{ editorText?: string; cancelled: boolean; aborted?: boolean }>({
			type: "navigate_tree",
			targetId,
			...options,
		});
		if (result.cancelled || result.aborted) return result;
		await this.inTurn(() => this.catchUp());
		// The branch's summary, when the move wrote one: the one entry of its kind the mirror didn't have.
		const summaryEntry = this.sessionManager
			.getEntries()
			.find((entry): entry is BranchSummaryEntry => entry.type === "branch_summary" && !known.has(entry.id));
		await this.observe({
			type: "session_tree",
			newLeafId: this.sessionManager.getLeafId(),
			oldLeafId,
			summaryEntry,
			fromExtension: summaryEntry ? (summaryEntry.fromHook ?? false) : undefined,
		});
		return result;
	}
	/** A label, set or cleared in the session (/tree's label editor, pi.setLabel). */
	private async setLabel(entryId: string, label: string | undefined): Promise<void> {
		try {
			await this.connection.request({ type: "set_label", entryId, ...(label === undefined ? {} : { label }) });
			await this.inTurn(() => this.catchUp());
		} catch (error) {
			this.report(error);
		}
	}
	/** /fork's choices: the user messages the mirror holds, as the session lists them. */
	getUserMessagesForForking(): Array<{ entryId: string; text: string }> {
		return this.sessionManager.getEntries().flatMap((entry) => {
			if (entry.type !== "message" || entry.message.role !== "user") return [];
			const text = messageText(entry.message.content);
			return text ? [{ entryId: entry.id, text }] : [];
		});
	}
	/**
	 * /reload: the client's own half (its settings, keybindings, extensions, and themes) reloads here,
	 * and the session's (its extensions, skills, prompts, and context files) in the session. A session
	 * or relay that won't reload is said so; the client's half has reloaded anyway.
	 */
	async reload(options?: { beforeSessionStart?: () => void | Promise<void> }): Promise<void> {
		await this.local.reload({
			beforeSessionStart: async () => {
				// The reload built the client's extensions a new runner; their actions go to the session again.
				this.routeExtensionActions();
				await options?.beforeSessionStart?.();
			},
		});
		try {
			await this.connection.request({ type: "reload" });
		} catch (error) {
			this.ui?.notify(
				`The session didn't reload: ${error instanceof Error ? error.message : String(error)}`,
				"warning",
			);
		}
		await this.refresh();
	}
	/** /export to HTML is written where the session runs, with its system prompt, tools, and renderers. */
	async exportToHtml(outputPath?: string): Promise<string> {
		return (await this.connection.request<{ path: string }>({ type: "export_html", outputPath })).path;
	}
	/** /export to a .jsonl path is written here, from the mirror: the session's branch as it stands. */
	exportToJsonl(outputPath?: string): string {
		return this.local.exportToJsonl(outputPath);
	}

	// ---------------------------------------------------------------------------------------------
	// The client's own: settings, resources, its extensions; and what of them is the session's
	// ---------------------------------------------------------------------------------------------

	get settingsManager() {
		return this.local.settingsManager;
	}
	/**
	 * The client's resource loader, but for what's the session's: its context files, skills, and
	 * prompts, which the startup lists and the editor completes. Its extensions and themes are this
	 * process's own, which is what's loaded here.
	 */
	get resourceLoader(): ResourceLoader {
		const local = () => this.local.resourceLoader;
		return {
			getExtensions: () => local().getExtensions(),
			getThemes: () => local().getThemes(),
			getSystemPrompt: () => local().getSystemPrompt(),
			getAppendSystemPrompt: () => local().getAppendSystemPrompt(),
			extendResources: (paths) => local().extendResources(paths),
			reload: (options) => local().reload(options),
			getSkills: () => ({ skills: this.sessionSkills(), diagnostics: [] }),
			getPrompts: () => ({ prompts: this.promptTemplates, diagnostics: local().getPrompts().diagnostics }),
			getAgentsFiles: () => ({
				agentsFiles: this.context.contextFiles.map((file) => ({ path: file.path, content: "" })),
			}),
			getSystemPromptSource: () => this.context.systemPromptSource,
			getAppendSystemPromptSources: () => this.context.appendSystemPromptSources,
		};
	}
	/**
	 * The client's model runtime, but for the models, which are the session's: what /model lists,
	 * Ctrl+P goes through, and /model's search finds are the session's (get_available_models),
	 * since only the session calls a model, and a refresh of the catalogs asks the session for them
	 * again. The rest (logging in and out, credentials) is the client's own, which has none.
	 */
	get modelRuntime(): ModelRuntime {
		const target = this.local.modelRuntime;
		if (this.modelsView?.target !== target) {
			const remote = this;
			const find = (provider: string, id: string) =>
				remote.models.find((model) => model.provider === provider && model.id === id);
			const view = new Proxy(target, {
				get(runtime, property) {
					switch (property) {
						case "getAvailableSnapshot":
							return () => remote.models;
						case "getAvailable":
							return async (provider?: string) =>
								provider ? remote.models.filter((model) => model.provider === provider) : remote.models;
						case "getModel":
							return (provider: string, id: string) => find(provider, id) ?? runtime.getModel(provider, id);
						case "getError":
							return () => remote.modelsError;
						case "refresh":
							return () => remote.refreshModels();
					}
					const value = Reflect.get(runtime, property, runtime);
					return typeof value === "function" ? value.bind(runtime) : value;
				},
			});
			this.modelsView = { target, view };
		}
		return this.modelsView.view;
	}
	/**
	 * The client's extension runner, with the session's extension commands added to what it lists, so
	 * the editor completes them and the interactive mode treats them as commands (run at once, not
	 * queued). Running one sends it to the session (`prompt`).
	 */
	get extensionRunner(): ExtensionRunner {
		const target = this.local.extensionRunner;
		if (this.runnerView?.target !== target) {
			const extra = () => this.sessionOnlyCommands(target);
			const view = new Proxy(target, {
				get(runner, property) {
					if (property === "getRegisteredCommands") return () => [...runner.getRegisteredCommands(), ...extra()];
					if (property === "getCommand")
						return (name: string) =>
							runner.getCommand(name) ?? extra().find((command) => command.invocationName === name);
					const value = Reflect.get(runner, property, runner);
					return typeof value === "function" ? value.bind(runner) : value;
				},
			});
			this.runnerView = { target, view };
		}
		return this.runnerView.view;
	}
	/** The session's extension commands the client doesn't have, as the client's runner lists commands. */
	private sessionOnlyCommands(runner: ExtensionRunner): ResolvedCommand[] {
		const builtIn = new Set(BUILTIN_SLASH_COMMANDS.map((command) => command.name));
		return this.commands
			.filter(
				(command) =>
					command.source === "extension" && !builtIn.has(command.name) && !runner.getCommand(command.name),
			)
			.map((command) => ({
				name: command.name,
				invocationName: command.name,
				description: command.description,
				sourceInfo: command.sourceInfo,
				handler: (args: string) => this.prompt(args ? `/${command.name} ${args}` : `/${command.name}`),
			}));
	}
	/** The session's prompt templates, then the client's own that the session doesn't have. */
	get promptTemplates(): PromptTemplate[] {
		const session: PromptTemplate[] = this.commands
			.filter((command) => command.source === "prompt")
			.map((command) => ({
				name: command.name,
				description: command.description ?? "",
				content: "",
				sourceInfo: command.sourceInfo,
				filePath: command.sourceInfo.path,
			}));
		const names = new Set(session.map((template) => template.name));
		return [...session, ...this.local.promptTemplates.filter((template) => !names.has(template.name))];
	}
	/** The session's skills, from its `skill:` commands. */
	private sessionSkills(): Skill[] {
		return this.commands
			.filter((command) => command.source === "skill" && command.name.startsWith("skill:"))
			.map((command) => ({
				name: command.name.slice("skill:".length),
				description: command.description ?? "",
				filePath: command.sourceInfo.path,
				baseDir: command.sourceInfo.baseDir ?? dirname(command.sourceInfo.path),
				sourceInfo: command.sourceInfo,
				disableModelInvocation: false,
			}));
	}
	get scopedModels() {
		return this.local.scopedModels;
	}
	setScopedModels(models: Parameters<AgentSession["setScopedModels"]>[0]): void {
		this.local.setScopedModels(models);
	}
	/**
	 * Tool rows draw with the client's renderers: its extensions' (whose tools never run here, as the
	 * local session has none active) and pi's built-in ones.
	 */
	getToolDefinition(name: string) {
		return this.local.extensionRunner.getAllRegisteredTools().find((tool) => tool.definition.name === name)
			?.definition;
	}

	/** Binds the client's extensions to the TUI, with what they'd do to the session sent there. */
	async bindExtensions(bindings: ExtensionBindings): Promise<void> {
		this.ui = bindings.uiContext ?? this.ui;
		this.bound();
		this.shutdownHandler = bindings.shutdownHandler ?? this.shutdownHandler;
		this.routeExtensionActions();
		await this.local.bindExtensions(bindings);
	}

	private routeExtensionActions(): void {
		const runner = this.local.extensionRunner;
		const refuse = (what: string) => () =>
			runner.emitError({ extensionPath: "<client>", event: what, error: notCarried(what).message });
		const report = (error: unknown) => this.report(error);
		runner.bindCore(
			{
				sendMessage: refuse("pi.sendMessage"),
				sendUserMessage: (content, options) => {
					const text =
						typeof content === "string"
							? content
							: content.map((part) => (part.type === "text" ? part.text : "")).join("");
					this.prompt(text, {
						streamingBehavior: options?.deliverAs ?? (this.isStreaming ? "followUp" : undefined),
						source: "extension",
					}).catch(report);
				},
				appendEntry: refuse("pi.appendEntry"),
				appendUsage: refuse("pi.appendUsage"),
				setSessionName: (name) => this.setSessionName(name),
				getSessionName: () => this.sessionName,
				setLabel: (entryId, label) => void this.setLabel(entryId, label),
				getActiveTools: () => this.local.getActiveToolNames(),
				getAllTools: () => this.local.getAllTools(),
				getSettings: () => this.local.settingsManager.getSettings(),
				setActiveTools: refuse("pi.setActiveTools"),
				refreshTools: () => {},
				getCommands: (): SlashCommandInfo[] => [
					...this.commands,
					...runner
						.getRegisteredCommands()
						.filter((command) => !this.sessionCommands.has(command.invocationName))
						.map((command) => ({
							name: command.invocationName,
							description: command.description,
							source: "extension" as const,
							sourceInfo: command.sourceInfo,
						})),
				],
				setModel: async (model) => {
					await this.setModel(model);
					return true;
				},
				getThinkingLevel: () => this.thinkingLevel,
				setThinkingLevel: (level) => this.setThinkingLevel(level),
			},
			{
				getModel: () => this.model,
				getScopedModels: () => this.local.scopedModels,
				isIdle: () => this.isIdle,
				isProjectTrusted: () => this.local.settingsManager.isProjectTrusted(),
				getSignal: () => undefined,
				abort: () => void this.abort().catch(report),
				hasPendingMessages: () => this.pendingMessageCount > 0,
				shutdown: () => this.shutdownHandler?.(),
				getContextUsage: () => this.getContextUsage(),
				compact: (options) =>
					void this.compact(options?.customInstructions).then(options?.onComplete, options?.onError),
				getSystemPrompt: () => "",
			},
		);
	}

	// ---------------------------------------------------------------------------------------------
	// The session's dialogs, drawn here
	// ---------------------------------------------------------------------------------------------

	private async dialog(request: RpcExtensionUIRequest): Promise<void> {
		// What the session sent before this is drawn, and heard by the client's extensions, first: a
		// dialog a tool asks for comes after its call's row, and after the extensions heard it start.
		const before = Promise.all([this.chain, this.heard]);
		await this.uiBound;
		await before;
		// Bound by now: bindExtensions sets it before releasing uiBound.
		const ui = this.ui!;
		switch (request.method) {
			case "cancel": {
				// The session stopped waiting (its turn was aborted, or it timed out), or a relay says
				// another client answered first.
				const open = this.dialogs.get(request.id);
				open?.abort();
				if (open && request.reason) ui?.notify(`The question was ${request.reason}.`);
				return;
			}
			case "notify":
				ui?.notify(request.message, request.notifyType);
				return;
			case "setStatus":
				ui?.setStatus(request.statusKey, request.statusText);
				return;
			case "setWidget":
				ui?.setWidget(request.widgetKey, request.widgetLines, { placement: request.widgetPlacement });
				return;
			case "setTitle":
				ui?.setTitle(request.title);
				return;
			case "set_editor_text":
				// A draft the user sees, and sends or not; never sent for them.
				ui?.setEditorText(request.text);
				return;
		}
		const { id } = request;
		const controller = new AbortController();
		this.dialogs.set(id, controller);
		const { signal } = controller;
		const timeout = "timeout" in request ? request.timeout : undefined;
		try {
			// An extension's client half draws it, if one claims it; otherwise it's pi's own dialog.
			const claimed = await this.local.extensionRunner.emitRemoteUiRequest({
				type: "remote_ui_request",
				method: request.method,
				title: request.title,
				options: "options" in request ? request.options : undefined,
				message: "message" in request ? request.message : undefined,
				placeholder: "placeholder" in request ? request.placeholder : undefined,
				prefill: "prefill" in request ? request.prefill : undefined,
				timeout,
				signal,
			});
			let answer: { value?: string; confirmed?: boolean; cancelled?: boolean } | undefined = claimed;
			if (!answer && !signal.aborted) {
				// Through the extensions' own UI, so they hear the session waiting on the user
				// (ui_prompt_start and ui_prompt_end), as the session's do.
				const runner = this.local.extensionRunner;
				const prompts = runner.hasUI() ? runner.getUIContext() : ui;
				switch (request.method) {
					case "select":
						answer = { value: await prompts.select(request.title, request.options, { signal, timeout }) };
						break;
					case "confirm":
						answer = { confirmed: await prompts.confirm(request.title, request.message, { signal, timeout }) };
						break;
					case "input":
						answer = { value: await prompts.input(request.title, request.placeholder, { signal, timeout }) };
						break;
					case "editor":
						answer = { value: await prompts.editor(request.title, request.prefill) };
						break;
				}
			}
			if (signal.aborted || !answer) return;
			if (typeof answer.confirmed === "boolean")
				this.connection.respond({ type: "extension_ui_response", id, confirmed: answer.confirmed });
			else if (answer.value !== undefined && !answer.cancelled)
				this.connection.respond({ type: "extension_ui_response", id, value: answer.value });
			else this.connection.respond({ type: "extension_ui_response", id, cancelled: true });
		} finally {
			this.dialogs.delete(id);
		}
	}

	// ---------------------------------------------------------------------------------------------
	// The runtime InteractiveMode holds
	// ---------------------------------------------------------------------------------------------

	private runtime(local: AgentSessionRuntime): AgentSessionRuntime {
		const remote = this;
		let rebind: ((session: AgentSession) => Promise<void>) | undefined;
		return {
			get session() {
				return remote as unknown as AgentSession;
			},
			get services() {
				return local.services;
			},
			get cwd() {
				return local.cwd;
			},
			get diagnostics() {
				return local.diagnostics;
			},
			get modelFallbackMessage() {
				return undefined;
			},
			setRebindSession(callback?: (session: AgentSession) => Promise<void>) {
				rebind = callback;
			},
			setBeforeSessionInvalidate() {},
			/** The client's own diagnostics, reported once (pi 1.6.0). */
			takeUnreportedDiagnostics() {
				return local.takeUnreportedDiagnostics();
			},
			/** /new: the session starts a new transcript, and the client takes it up. */
			async newSession(options?: { parentSession?: string; setup?: unknown; withSession?: unknown }) {
				if (options?.setup || options?.withSession) return remote.refused(REFUSED.setup);
				return remote.replaced(rebind, {
					type: "new_session",
					...(options?.parentSession ? { parentSession: options.parentSession } : {}),
				});
			},
			/** /resume, or an extension's switch: the path would be this side's, so it's refused. */
			async switchSession() {
				return remote.refused(REFUSED.resume);
			},
			/**
			 * /fork and /clone: the session forks (or clones its leaf) into a new session file, and the
			 * client takes it up.
			 */
			async fork(entryId: string, options?: { position?: "before" | "at"; withSession?: unknown }) {
				if (options?.withSession) return remote.refused(REFUSED.setup);
				const atLeaf = options?.position === "at" && entryId === remote.sessionManager.getLeafId();
				const result = await remote.replaced<{ cancelled: boolean; text?: string }>(
					rebind,
					atLeaf
						? { type: "clone" }
						: { type: "fork", entryId, ...(options?.position ? { position: options.position } : {}) },
				);
				return { cancelled: result.cancelled, selectedText: result.text };
			},
			async importFromJsonl() {
				return remote.refused(REFUSED.import);
			},
			async dispose() {
				await remote.connection.dispose();
				await local.dispose();
			},
		} as unknown as AgentSessionRuntime;
	}

	/**
	 * A command that gives the session another transcript (new_session, fork, clone): once the
	 * session has it, the mirror takes it up, its id and directory included, and the interactive mode
	 * draws it. A session or relay that refuses it is said so, and nothing changes: the interactive
	 * mode treats a runtime's throw as fatal, so this never throws.
	 */
	private async replaced<T extends { cancelled: boolean }>(
		rebind: ((session: AgentSession) => Promise<void>) | undefined,
		command: Rec,
	): Promise<T> {
		let result: T;
		try {
			result = await this.connection.request<T>(command);
		} catch (error) {
			return this.refused(error instanceof Error ? error.message : String(error)) as T;
		}
		if (result.cancelled) return result;
		await this.inTurn(async () => {
			this.state_ = await this.connection.request<RpcSessionState>({ type: "get_state" });
			this.heardLevel = this.state_.thinkingLevel;
			this.lastEntryId = undefined;
			this.sessionManager.mirrorEntries([], {
				replace: true,
				leafId: null,
				session: { id: this.state_.sessionId, cwd: this.state_.cwd },
			});
			await this.catchUp();
		});
		await this.refresh();
		await rebind?.(this as unknown as AgentSession);
		return result;
	}

	/** Says why something wasn't done, where the user asked for it, and reports it cancelled. */
	private refused(why: string): { cancelled: true } {
		this.ui?.notify(why, "error");
		return { cancelled: true };
	}
}
