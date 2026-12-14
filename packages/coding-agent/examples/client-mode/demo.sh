#!/usr/bin/env bash
# Client mode's demo: a pi session runs in RPC mode, inside a nono sandbox when there is one, and
# pi's own TUI runs on it from outside. The session's model is scripted (faux-model.ts), so nothing
# calls a model.
#
#   demo.sh client    the TUI here, starting the session as its child (--client)
#   demo.sh daemon    hold the session and serve it on $STATE/daemon.sock (daemon.ts, on the relay)
#   demo.sh attach    the TUI here, on the daemon's session (--client-socket); run it in two terminals
#   demo.sh session   the session alone, speaking RPC on stdin and stdout
#
# Try, in the TUI: "hello", "a long one" (Escape interrupts it; attach a second client midway),
# "board" (the board extension's two halves), "send a note" (an approval), "!ls ~" (runs where
# the session runs), and /new.
#
# Environment:
#   PI_CLIENT_DEMO        state dir (default: .demo at the repository's root)
#   NONO                  nono binary (default: nono on PATH; without one the session runs unsandboxed)
#   NONO_PROFILE          a nono profile for the session (default: none, nono's defaults)
#   PI_CLIENT_OWN_CONFIG  1 to run the TUI with your own pi configuration (~/.pi/agent) instead of the demo's
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../../.." && pwd)
state=${PI_CLIENT_DEMO:-$root/.demo}
nono=${NONO:-$(command -v nono || true)}
profile=${NONO_PROFILE:-}
resolver="file://$root/packages/coding-agent/src/experimental/source-resolver.ts"
pi=(node --import "$resolver" "$root/packages/coding-agent/src/cli.ts")
mkdir -p "$state/session/agent" "$state/session/sessions" "$state/session/tmp" "$state/session/work" "$state/client/agent"

session() {
	local run=(env PI_CODING_AGENT_DIR="$state/session/agent" PI_OFFLINE=1 TMPDIR="$state/session/tmp"
		"${pi[@]}" --mode rpc -e "$here/faux-model.ts" -e "$here/board.ts" -e "$here/approve.ts"
		--model faux/faux-1 --no-context-files --session-dir "$state/session/sessions")
	cd "$state/session/work"
	if [[ -z $nono ]]; then
		echo "demo: no nono found; the session runs unsandboxed" >&2
		exec "${run[@]}"
	fi
	local extra=()
	if [[ -n $profile ]]; then
		extra+=(--profile "$profile")
	else
		echo "demo: no NONO_PROFILE; nono's defaults may leave /tmp and Unix sockets open to the session" >&2
	fi
	# A Node from a Nix store lives there, so the session needs to read it.
	if [[ -d /nix/store ]]; then extra+=(-r /nix/store); fi
	# The session reads pi's source and writes only its own state; no network. The client's state,
	# beside it in .demo, is out of its reach.
	exec "$nono" run -s --no-audit --no-rollback --allow-cwd --block-net "${extra[@]}" \
		-r "$root/packages" -r "$root/node_modules" --read-file "$root/package.json" \
		--read-file "$root/tsconfig.json" --read-file "$root/tsconfig.base.json" \
		-a "$state/session" -- "${run[@]}"
}

client_env() {
	export PI_OFFLINE=1
	if [[ ${PI_CLIENT_OWN_CONFIG:-} != 1 ]]; then export PI_CODING_AGENT_DIR="$state/client/agent"; fi
}

case ${1:-} in
session) session ;;
client)
	client_env
	exec "${pi[@]}" --client "$here/demo.sh session" -e "$here/board.ts" "${@:2}"
	;;
daemon) exec node --import "$resolver" "$here/daemon.ts" "$state/daemon.sock" "$here/demo.sh session" ;;
attach)
	client_env
	exec "${pi[@]}" --client-socket "$state/daemon.sock" -e "$here/board.ts" "${@:2}"
	;;
*)
	sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'
	exit 2
	;;
esac
