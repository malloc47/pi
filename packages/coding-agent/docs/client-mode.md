# Client Mode

Client mode runs pi's own TUI on a session that runs in another process: pi in RPC mode inside a
sandbox, on another machine, or held by a daemon that several terminals attach to. The client
draws the session. The session runs the model, the tools, and the session file.

```bash
# The TUI here, with the session as its child, which it starts with a shell:
pi --client 'nono run --allow-cwd -- pi --mode rpc'

# The TUI here, on a session a relay serves on a Unix socket:
pi --client-socket ~/.pi/session.sock
```

Client mode has two halves, and both are in this package:

- **The client:** `pi --client <command>` and `pi --client-socket <path>`.
- **The relay** (`@earendil-works/pi-coding-agent/relay`): it holds one session and serves it to
  any number of clients. A daemon is a socket, a relay, and its own policy
  ([`examples/client-mode/daemon.ts`](../examples/client-mode/daemon.ts) is about 50 lines).

`--client <command>` talks RPC to the command's stdin and stdout. The command can be a session
itself, or a small pipe that connects to a host. `--client-socket <path>` connects to a Unix
socket and sends nothing before its first record, so the socket's permissions are its only check.
A host that wants a token runs `--client` with a pipe that presents the token first, then passes
the records through.

## What the client does

The client mirrors the session: its state (`get_state`), its entries (`get_entries`), and its
events. It rebuilds the streamed message from the deltas. What you type goes to the session:
prompts, steers, follow-ups, aborts, `!` commands, and model and thinking changes.

- **What's the session's:** its directory, context files, skills, prompts, commands, models, and
  tree, read over RPC.
  - The footer, the title, and the startup name the session's directory and list its context files.
  - `/model`, its search, and Ctrl+P list and change the session's models.
  - The session's commands complete in the client. A command both halves have runs in the session.
  - `/tree`, `/fork`, `/clone`, `/new`, `/export`, and `/reload` work on the session.
- **What's the client's:** settings, themes, keybindings, and the client's extensions, with their
  renderers, commands, and widgets. They load from the client's own directory, never the
  session's. The client runs no tools, and loads none of pi's MCP, codemode, tool-search, or
  llama.cpp extensions. It needs no model credentials.
- **What it refuses:** `/resume` and `/import`, in plain words, because their files are on the
  client's side. It also refuses `pi.appendEntry` and `pi.appendUsage` from the client's
  extensions, because only the session writes its file.
- **A client that can't start** says why in one line and exits 1.

### An extension in two halves

The same extension can load in the session and in the client. Each half does its own part:

- The session's half asks for input over RPC (`ctx.ui.select`, `input`, `confirm`, `editor`).
- The client's half draws that dialog with a component of its own. It handles the
  `remote_ui_request` event, whose first handler to return `{ value }`, `{ confirmed }`, or
  `{ cancelled }` answers the dialog. One that returns nothing leaves it to pi's own dialog.
  `event.signal` aborts when the session stops waiting, or when another client answered first.
- Both halves read the session's entries from `ctx.sessionManager`. In the client, that's the
  mirror, which takes each entry with the event that announces it.
- `ctx.mode` is `"tui"` in the client. A half can tell which side it runs on from `--client` or
  `--client-socket` in `process.argv`.

[`examples/client-mode/board.ts`](../examples/client-mode/board.ts) is one: a decision board that
the session asks for and the client draws.

### What the client's extensions hear

The client's extensions hear the session's events as the session's own extensions do, in the same
shapes and order:

- `agent_start`, `agent_end`, `agent_settled`, and `turn_start`, whose `turnIndex` counts the
  run's turns. A client that joins mid-run counts from there.
- `message_start`, `message_update`, and `message_end`. A `message_update` carries the client's
  snapshot of the streaming message, as `message` and as the delta's `partial`.
- `tool_execution_start`, `tool_execution_update`, and `tool_execution_end`.
- `session_info_changed` and `session_compact`.
- `thinking_level_select`, on each change of the session's level, whoever made it.
- `session_tree`, for a `/tree` move made in this client. RPC announces no other.
- `ui_prompt_start` and `ui_prompt_end`, around each of the session's dialogs the client draws.

They only observe. The session has already acted on its own extensions' answers and written what
they made, so a client's handler's result is ignored. A `message_end` handler's returned message
changes nothing, and each handler gets the session's message.

A `message_end` reaches them once the mirror has the message's entry, so `ctx.sessionManager`
has it. In the session, a `message_end` handler runs before the entry is written, since it may
replace the message. Each event reaches them after they've handled the one before, on a chain of
their own, so a slow handler never holds up drawing. A session's dialog waits for the events
before it, so it's drawn after a tool call's row and heard after the call's start.

What they don't hear, and why:

- `turn_end` and `agent_before_settle`: these are the session's boundaries. Their handlers add the
  session's entries and can continue its run. RPC carries none of their state (the context
  preview, the entry ids).
- `before_agent_start`, `context`, `context_with_system`, `before_provider_request`,
  `before_provider_headers`, `after_provider_response`, `provider_stream_event`, and the cache
  warming decision: these shape the session's model calls, which happen in its process.
- `tool_call` and `tool_result`: these block and change the session's tool calls.
- `session_before_switch`, `session_before_fork`, `session_before_compact`, and
  `session_before_tree`: these can cancel what the session does.
- `session_compact_failed`: RPC's `compaction_end` doesn't say whether the failed compaction's
  content came from an extension (`fromExtension`).
- A model change made anywhere but this client: RPC announces none.

The rest are the client's own, as in any pi: `session_start` and `session_shutdown`, `input` for
what's typed, `user_bash`, `model_select` for a change made here, `resources_discover`, and
`remote_ui_request`.

## The relay

```ts
import { SessionRelay, spawnSession } from "@earendil-works/pi-coding-agent/relay";

const relay = new SessionRelay();
relay.use(spawnSession("pi --mode rpc"));
createServer((socket) => relay.attach(socket)).listen(path);
```

The entry point loads none of the rest of pi. What the relay does on its own:

- **It's the session's only writer.** A client's record goes to the session under an id of the
  relay's (`relay-N`). The session's response goes back to that client alone, under the client's id.
  A response to any other id answers the host's own record, so no client hears it.
- **The snapshot and the catch-up.** A client's first `get_entries` without `since` is its
  snapshot. Right after its response, the relay sends what the session streams only once, so a
  client that joins mid-run draws the run where it is:
  1. `agent_start` and `turn_start`, if a run is going;
  2. each running tool's `tool_execution_start` and its latest `tool_execution_update`;
  3. the streamed assistant message's `message_start` and its `message_update`s so far, a block's
     consecutive deltas joined into one;
  4. the latest `setStatus`, `setWidget`, and `setTitle`;
  5. the session's dialogs still waiting.

  The live records follow. A client that never takes a snapshot hears only the live records, and
  no dialogs.
- **The session's dialogs.** Every client that has caught up is shown each one. The first answer
  settles it, and each other client that shows it gets a `cancel` with a reason
  (`{ "type": "extension_ui_request", "id", "method": "cancel", "reason": "answered in another client" }`),
  which the client shows as "The question was answered in another client." A client that closes
  a dialog (Escape) closes it only there. When the last client showing it closes it, it is settled
  as cancelled, as Escape in pi's own TUI does. Only a client that was shown a dialog answers it.
- **The session's life.** When the session ends, or the host replaces it (`use()`), the relay
  answers each client record still waiting with an error, and withdraws its dialogs. The clients
  stay attached and follow the next session.
- **Bounds.** A record longer than `maxRecordBytes` (8 MiB) disconnects the client that sent it.
  So does holding more than `maxUnreadBytes` (64 MiB) for a client that doesn't read.

A relay of your own (in another language, say) does the same, and the client works on it. The
client also reads these at startup: `get_state`, `get_session_stats`, and
`get_available_thinking_levels`, which it needs; and `get_commands`, `get_context_files`, and
`get_available_models`, which it does without. A record the relay refuses is answered with
`success: false` and an `error`, which the client shows as a notice. A refusal never ends the client.

### Writing a host

The relay holds no policy of its own. A host adds its policy through the options:

| Option | What it's for |
|---|---|
| `command(record, client)` | What a client's record does: `{ kind: "forward" }`, or forward a `record` rebuilt from the fields you allow, `{ kind: "refuse", error }`, or `{ kind: "handled" }` when the host answers it itself with `client.send()`. A host whose clients aren't trusted rebuilds what it forwards and refuses the rest. |
| `pass(record)` | Whether a session record reaches the clients. |
| `dialogs: "host"` | No client sees the session's dialogs, because the host answers them on its own handle on the session. |
| `hostPrefix` | The prefix of the host's own ids (`relay:` by default). Nothing the session writes under it reaches a client, so a session can't forge the host's dialogs. A client's answer under it goes to `answer(response, client)`. |
| `caughtUp(client)` | A client has drawn the snapshot. Show it the host's own waiting dialogs now, with `client.send()`. |
| `answerAfterMs` | An answer that comes sooner than this after a dialog reached the client is dropped, and the dialog is asked again. A select takes an Enter typed for the editor. |
| `answered`, `detached`, `ended`, `reopen`, `log` | A response on its way to a client; a client gone; the session ended on its own; a session opened again for a record that needs one; what the relay did on its own. |

`attach(stream, { buffered, number })` serves any duplex stream. `buffered` is what the host read
past its own handshake, read as the client's. `SessionPort` is the relay's handle on the session.
`spawnSession(command)` and `streamSession(input, output)` make one. A host that drives the session
itself too (sends its own prompts, answers its dialogs) implements `SessionPort` over its own
handle, and writes its own records under ids that don't start with `relay-`.

Who may attach is the host's to decide. `daemon.ts` makes its socket readable and writable by its
owner alone. A host that serves anyone else checks them first, then hands the connection to
`attach()`.

## The RPC client mode adds

Each is an addition that a host that doesn't send it never sees ([RPC Commands](rpc-commands.md)):

- `navigate_tree`, `abort_branch_summary`, `set_label`, `abort_compaction`, `reload`, and
  `get_context_files`;
- `position` on `fork`, `direction` on `cycle_model`, and `cwd` in `get_state`;
- a `cancel` record (`extension_ui_request` with `method: "cancel"`) when a dialog's signal aborts
  or its timeout passes, so a client closes what it shows.

## The demo

[`examples/client-mode/demo.sh`](../examples/client-mode/demo.sh) runs a session on a scripted
model, in a nono sandbox when nono is on `PATH`. `demo.sh client` opens the TUI on its own
session. `demo.sh daemon` serves one on a socket, and `demo.sh attach` attaches to it. Run attach in
two terminals, and attach the second partway through "a long one".
