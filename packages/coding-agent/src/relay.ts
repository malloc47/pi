// The session relay's entry point, `@earendil-works/pi-coding-agent/relay`: a relay of one RPC
// session to any number of clients, the host side of client mode. It loads none of the rest of pi.

export { InFlight } from "./modes/relay/in-flight.ts";
export {
	type RpcRecord,
	type SessionListener,
	type SessionPort,
	type SpawnedSession,
	type StreamSession,
	spawnSession,
	streamSession,
} from "./modes/relay/session-port.ts";
export {
	type CommandVerdict,
	type RelayClient,
	SessionRelay,
	type SessionRelayOptions,
} from "./modes/relay/session-relay.ts";
