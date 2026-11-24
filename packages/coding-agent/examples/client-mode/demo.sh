#!/usr/bin/env bash
# Client mode's demo: a pi session runs in RPC mode inside a nono sandbox, and pi's own TUI runs on it
# from outside the sandbox. The session's model is scripted (faux-model.ts), so nothing calls a model.
#
#   demo.sh client    the TUI here, starting the sandboxed session as its child (--client)
#   demo.sh relay     hold the sandboxed session and serve it on $STATE/relay.sock (relay.ts)
#   demo.sh attach    the TUI here, on the relay's session (--client-socket); run it in two terminals
#   demo.sh session   the sandboxed session alone, speaking RPC on stdin and stdout
#
# Try, in the TUI: "hello", "a long one" (Escape interrupts it), "board" (the board extension's two
# halves), "decide" (majordomo's decision board), "send a note" (an approval), "!ls ~" (runs in the
# session's sandbox), and /new.
#
# Environment:
#   PI_CLIENT_DEMO        state dir (default: .demo at the repository's root)
#   NONO                  nono binary (default: nono on PATH; without one the session runs unsandboxed)
#   MAJORDOMO             majordomo's checkout (default: ~/src/majordomo): its nono profile, and its decide
#                         tool in the session with decide-client.ts in the TUI
#   NONO_PROFILE          nono profile (default: majordomo's lib/nono-linux.json)
#   PI_CLIENT_OWN_CONFIG  1 to run the TUI with your own pi configuration (~/.pi/agent) instead of the demo's
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../../.." && pwd)
state=${PI_CLIENT_DEMO:-$root/.demo}
nono=${NONO:-$(command -v nono || true)}
majordomo=${MAJORDOMO:-$HOME/src/majordomo}
profile=${NONO_PROFILE:-$majordomo/lib/nono-linux.json}
resolver="file://$root/packages/coding-agent/src/experimental/source-resolver.ts"
pi=(node --import "$resolver" "$root/packages/coding-agent/src/cli.ts")
mkdir -p "$state/session/agent" "$state/session/sessions" "$state/session/tmp" "$state/session/work" "$state/client/agent"

# majordomo's decide tool, in both places: the session runs it, the client draws with it.
decide=()
decide_client=()
grants=()
if [[ -f $majordomo/kits/decide/pi/decide.ts ]]; then
	decide=(-e "$majordomo/kits/decide/pi/decide.ts")
	decide_client=(-e "$majordomo/kits/decide/pi/decide.ts" -e "$here/decide-client.ts")
	grants=(-r "$majordomo/plugin" -r "$majordomo/kits/decide" --read-file "$majordomo/tsconfig.json")
fi

session() {
	local run=(env PI_CODING_AGENT_DIR="$state/session/agent" PI_OFFLINE=1 TMPDIR="$state/session/tmp"
		"${pi[@]}" --mode rpc -e "$here/faux-model.ts" -e "$here/board.ts" -e "$here/approve.ts" "${decide[@]}"
		--model faux/faux-1 --no-context-files --session-dir "$state/session/sessions")
	cd "$state/session/work"
	if [[ -z $nono ]]; then
		echo "demo: no nono found; the session runs unsandboxed" >&2
		exec "${run[@]}"
	fi
	local profile_args=()
	if [[ -f $profile ]]; then
		profile_args=(--profile "$profile")
	else
		echo "demo: no profile at $profile; nono's defaults leave /tmp and Unix sockets open to the session" >&2
	fi
	# The session reads pi's source and the Nix store and writes only its own state; no network. The
	# client's state, beside it in .demo, is out of its reach.
	exec "$nono" run -s --no-audit --no-rollback --allow-cwd --block-net "${profile_args[@]}" \
		-r /nix/store -r "$root/packages" -r "$root/node_modules" --read-file "$root/package.json" \
		--read-file "$root/tsconfig.json" --read-file "$root/tsconfig.base.json" "${grants[@]}" \
		-a "$state/session" -- "${run[@]}"
}

client_env() {
	export PI_OFFLINE=1 MAJORDOMO="$majordomo"
	if [[ ${PI_CLIENT_OWN_CONFIG:-} != 1 ]]; then export PI_CODING_AGENT_DIR="$state/client/agent"; fi
}

case ${1:-} in
session) session ;;
client)
	client_env
	exec "${pi[@]}" --client "$here/demo.sh session" -e "$here/board.ts" "${decide_client[@]}" "${@:2}"
	;;
relay) exec node "$here/relay.ts" "$state/relay.sock" "$here/demo.sh session" ;;
attach)
	client_env
	exec "${pi[@]}" --client-socket "$state/relay.sock" -e "$here/board.ts" "${decide_client[@]}" "${@:2}"
	;;
*)
	sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'
	exit 2
	;;
esac
