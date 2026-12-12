/**
 * Client mode: pi's interactive mode on a session that runs in another process, such as inside a
 * sandbox. RemoteAgentSession stands where InteractiveMode expects an AgentSession:
 * - it mirrors the session's state (get_state), entries (get_entries), and events, rebuilding the
 *   streamed assistant message from RPC's deltas;
 * - it forwards what the principal does (prompt, steer, abort, model and thinking changes);
 * - it draws the session's dialogs, offering each to the client's extensions first
 *   (remote_ui_request), so an extension's client half can draw a custom component for it.
 * What's the client's own (settings, themes, keybindings, the client's extensions with their
 * renderers, commands, and widgets) comes from a local AgentSession that never runs the agent, on
 * the mirror's session manager.
 */

import type { AgentMessage, AgentState, ThinkingLevel } from "@earendil-works/pi-agent-core";
import {
	type AssistantMessage,
	type ImageContent,
	type Model,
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
import type { ExtensionUIContext } from "../../core/extensions/index.ts";
import { type SessionEntry, SessionManager } from "../../core/session-manager.ts";
import type { RpcExtensionUIRequest, RpcSessionState } from "../rpc/rpc-types.ts";
import { RpcConnection } from "./rpc-connection.ts";

type Rec = Record<string, any>;

/** The client's first look at the session: enough to build the mirror's session manager. */
export interface RemoteTarget {
	connection: RpcConnection;
	sessionManager: SessionManager;
}

/**
 * Connects to the session and makes the (empty) session manager the local runtime will mirror into.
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

/** The session events a client extension hears, as it would in the session: they only observe. */
const OBSERVED = new Set([
	"agent_start",
	"agent_end",
	"agent_settled",
	"turn_start",
	"message_start",
	"tool_execution_start",
	"tool_execution_end",
]);

const notCarried = (what: string) => new Error(`${what} isn't carried to the session in client mode`);

export class RemoteAgentSession {
	private state_!: RpcSessionState;
	private steering: readonly string[] = [];
	private followUps: readonly string[] = [];
	private retry = 0;
	private stats: SessionStats | undefined;
	private levels: ThinkingLevel[] = [];
	private sessionCommands = new Set<string>();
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
		// The local session's own bookkeeping (its model and thinking entries) is replaced by the session's.
		remote.sessionManager.mirrorEntries(snapshot.entries, { replace: true, leafId: snapshot.leafId });
		remote.lastEntryId = snapshot.entries.at(-1)?.id;
		await remote.refresh();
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
		return () => this.listeners.delete(listener);
	}

	/** Stats, thinking levels, and the session's commands, which RPC answers but doesn't announce. */
	private async refresh(): Promise<void> {
		const [stats, levels, commands] = await Promise.all([
			this.connection.request<SessionStats>({ type: "get_session_stats" }),
			this.connection.request<{ levels: ThinkingLevel[] }>({ type: "get_available_thinking_levels" }),
			this.connection.request<{ commands: Array<{ name: string }> }>({ type: "get_commands" }),
		]);
		this.stats = stats;
		this.levels = levels.levels;
		this.sessionCommands = new Set(commands.commands.map((command) => command.name));
	}

	/** Takes the entries the session appended since the last look; RPC announces only some. */
	private async catchUp(): Promise<void> {
		let result: { entries: SessionEntry[]; leafId: string | null };
		try {
			result = await this.connection.request({ type: "get_entries", since: this.lastEntryId });
		} catch {
			result = await this.connection.request({ type: "get_entries" });
			this.sessionManager.mirrorEntries([], { replace: true });
		}
		this.sessionManager.mirrorEntries(result.entries, { leafId: result.leafId });
		this.lastEntryId = result.entries.at(-1)?.id ?? this.lastEntryId;
	}

	private async apply(record: Rec): Promise<void> {
		let event = record as AgentSessionEvent;
		switch (record.type) {
			case "agent_start":
				this.state_.isStreaming = true;
				break;
			case "agent_end":
				this.state_.isStreaming = false;
				break;
			case "queue_update":
				this.steering = record.steering;
				this.followUps = record.followUp;
				break;
			case "compaction_start":
				this.state_.isCompacting = true;
				break;
			case "compaction_end":
				this.state_.isCompacting = false;
				await this.catchUp();
				break;
			case "entry_appended":
				await this.catchUp();
				break;
			case "auto_retry_start":
				this.retry = record.attempt;
				break;
			case "auto_retry_end":
				this.retry = 0;
				break;
			case "thinking_level_changed":
				this.state_.thinkingLevel = record.level;
				break;
			case "session_info_changed":
				this.state_.sessionName = record.name;
				await this.catchUp();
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
				// A client that joined mid-message sees it whole at its end.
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
		// A settled run is caught up before anyone hears of it; a message's entry, after.
		if (record.type === "agent_settled") await this.settle();
		this.emit(event);
		if (record.type === "message_end") await this.catchUp();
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
		for (const listener of this.listeners) listener(event);
		if (OBSERVED.has(event.type)) void this.local.extensionRunner.emit(event as never);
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
	// What the principal does, forwarded
	// ---------------------------------------------------------------------------------------------

	async prompt(text: string, options: PromptOptions = {}): Promise<void> {
		// A command only the client has (an extension's client half) runs here; every other input,
		// the session's commands included, is the session's.
		const command = /^\/(\S+)/.exec(text)?.[1];
		const clientCommand = this.local.extensionRunner
			.getRegisteredCommands()
			.some((c) => c.invocationName === command);
		if (command && clientCommand && !this.sessionCommands.has(command)) {
			return this.local.prompt(text, options);
		}
		const settled = new Promise<void>((resolve) => this.settledWaiters.push(resolve));
		const { disposition } = await this.connection.request<{ disposition: PromptDisposition }>({
			type: "prompt",
			message: text,
			images: options.images,
			streamingBehavior: options.streamingBehavior,
		});
		options.preflightResult?.(disposition);
		// As in the session, a prompt that started a run returns once the run has settled.
		if (disposition === "started") await settled;
	}
	async steer(text: string, images?: ImageContent[]) {
		return (await this.connection.request({ type: "steer", message: text, images })).disposition;
	}
	async followUp(text: string, images?: ImageContent[]) {
		return (await this.connection.request({ type: "follow_up", message: text, images })).disposition;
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
	abortCompaction(): void {
		void this.abort().catch(() => {});
	}
	abortRetry(): void {
		void this.connection.request({ type: "abort_retry" }).catch(() => {});
	}
	abortBranchSummary(): void {}
	async setModel(model: Model<any>): Promise<void> {
		this.state_.model = await this.connection.request({
			type: "set_model",
			provider: model.provider,
			modelId: model.id,
		});
		this.levels = (await this.connection.request({ type: "get_available_thinking_levels" })).levels;
	}
	async cycleModel(): Promise<ModelCycleResult | undefined> {
		const result = await this.connection.request<ModelCycleResult | null>({ type: "cycle_model" });
		if (!result) return undefined;
		this.state_.model = result.model;
		this.state_.thinkingLevel = result.thinkingLevel;
		this.levels = (await this.connection.request({ type: "get_available_thinking_levels" })).levels;
		return result;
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
	async navigateTree(): Promise<never> {
		throw notCarried("/tree");
	}
	getUserMessagesForForking(): never {
		throw notCarried("/fork");
	}
	async reload(): Promise<never> {
		throw notCarried("/reload");
	}
	async exportToHtml(): Promise<never> {
		throw notCarried("/export");
	}
	async exportToJsonl(): Promise<never> {
		throw notCarried("/export");
	}

	// ---------------------------------------------------------------------------------------------
	// The client's own: settings, resources, models for display, its extensions
	// ---------------------------------------------------------------------------------------------

	get settingsManager() {
		return this.local.settingsManager;
	}
	get resourceLoader() {
		return this.local.resourceLoader;
	}
	get modelRuntime() {
		return this.local.modelRuntime;
	}
	get extensionRunner() {
		return this.local.extensionRunner;
	}
	get promptTemplates() {
		return this.local.promptTemplates;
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
					}).catch(report);
				},
				appendEntry: refuse("pi.appendEntry"),
				appendUsage: refuse("pi.appendUsage"),
				setSessionName: (name) => this.setSessionName(name),
				getSessionName: () => this.sessionName,
				setLabel: refuse("pi.setLabel"),
				getActiveTools: () => this.local.getActiveToolNames(),
				getAllTools: () => this.local.getAllTools(),
				getSettings: () => this.local.settingsManager.getSettings(),
				setActiveTools: refuse("pi.setActiveTools"),
				refreshTools: () => {},
				getCommands: () => [],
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
		await this.uiBound;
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
				// A draft the principal sees, and sends or not; never sent for them.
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
				switch (request.method) {
					case "select":
						answer = { value: await ui.select(request.title, request.options, { signal, timeout }) };
						break;
					case "confirm":
						answer = { confirmed: await ui.confirm(request.title, request.message, { signal, timeout }) };
						break;
					case "input":
						answer = { value: await ui.input(request.title, request.placeholder, { signal, timeout }) };
						break;
					case "editor":
						answer = { value: await ui.editor(request.title, request.prefill) };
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
			async newSession() {
				const result = await remote.connection.request<{ cancelled: boolean }>({ type: "new_session" });
				if (!result.cancelled) {
					remote.state_ = await remote.connection.request({ type: "get_state" });
					remote.lastEntryId = undefined;
					remote.sessionManager.mirrorEntries([], { replace: true });
					await remote.catchUp();
					await remote.refresh();
					await rebind?.(remote as unknown as AgentSession);
				}
				return result;
			},
			async switchSession() {
				throw notCarried("/resume");
			},
			async fork() {
				throw notCarried("/fork");
			},
			async importFromJsonl() {
				throw notCarried("/import");
			},
			async dispose() {
				await remote.connection.dispose();
				await local.dispose();
			},
		} as unknown as AgentSessionRuntime;
	}
}
