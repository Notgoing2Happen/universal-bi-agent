/**
 * What this agent says about itself on every connect and every poll (2026-11-29, agent v0.1.61).
 *
 * Until v0.1.60 the sidecar sent its version and capabilities once, at startup, to POST /api/agent/register. The platform
 * kept them in the web process's memory for five minutes and nothing read them, so no page could say which agent a key was
 * running. On 2026-11-29 that one post failed on a transient error right after an install and was never sent again, and
 * nothing noticed. Now the two requests the platform already records as the agent being alive carry them: the event
 * stream's connect and every poll. The platform reads them (apps/web/lib/agent-info.ts in the platform repo) and the agent
 * keys list shows each key's agent: its version, and whether its realigner is the platform's, which decides whether a
 * large file's answer is taken from it.
 *
 * Describing the agent never stops it working. If anything here fails, the requests go without these headers (the
 * platform shows the version as not reported) and the reason is logged, once. A header value fetch would refuse (a line
 * break in the version) is caught here for the same reason: fetch throwing would end the stream and every poll.
 */
import { getAgentVersion } from './version';
import { isDuckdbAvailable } from './duckdb-engine';
import { nativeEngineAllowed } from './engine-acquire';
import { VENDORED_REALIGNER } from './integrity/vendored-stamp';
import type { AgentConfig } from './config';

export const AGENT_VERSION_HEADER = 'X-Agent-Version';
export const AGENT_CAPABILITIES_HEADER = 'X-Agent-Capabilities';

export interface AgentCapabilities {
  supportsPushdown: boolean;
  pushdownContractVersion: number;
  supportsChunkedResponse: boolean;
  supportsDuckdb: boolean;
  canAcquireDuckdb: boolean;
  querySpecContractVersion: number;
  realignerSourceHash: string;
}

/** What this agent can do now. DuckDB is read each time: the engine is acquired lazily, so it can appear mid-session. */
export function agentCapabilities(config?: Partial<AgentConfig> | null): AgentCapabilities {
  return {
    // Aggregation pushdown (phase 1). Bump pushdownContractVersion only on a wire-breaking change.
    supportsPushdown: true,
    pushdownContractVersion: 1,
    supportsChunkedResponse: true,
    // Query-spec contract 2 needs a DuckDB engine: whether one is present now.
    supportsDuckdb: isDuckdbAvailable(),
    // Whether the agent may acquire DuckDB when it is absent (the allowNativeEngine policy).
    canAcquireDuckdb: nativeEngineAllowed(config),
    querySpecContractVersion: 2,
    // Which copy of the platform's realigner this agent runs (scripts/sync-integrity.mjs).
    realignerSourceHash: VENDORED_REALIGNER.sourceHash,
  };
}

/** Printable ASCII with no spaces or line breaks: what any HTTP client sends as a header value. */
const SENDABLE = /^[\x21-\x7e]{1,64}$/;

let reportedFailure = false;

/**
 * The headers for the event stream's connect and for every poll. Never throws: on a failure it returns no headers, so
 * the request still goes, and logs why, once.
 */
export function agentInfoHeaders(
  config?: Partial<AgentConfig> | null,
  log: (message: string) => void = (m) => console.error(m),
): Record<string, string> {
  try {
    const version = getAgentVersion();
    if (!SENDABLE.test(version)) throw new Error(`the version ${JSON.stringify(version)} cannot be sent as a header`);
    const capabilities = JSON.stringify(agentCapabilities(config));
    if (!/^[\x20-\x7e]+$/.test(capabilities)) throw new Error('the capabilities cannot be sent as a header');
    return { [AGENT_VERSION_HEADER]: version, [AGENT_CAPABILITIES_HEADER]: capabilities };
  } catch (err) {
    if (!reportedFailure) {
      reportedFailure = true;
      log(`[Agent] sending no version to the platform: ${err instanceof Error ? err.message : String(err)}`);
    }
    return {};
  }
}

/** Test-only: the failure is logged once per process; this lets a test see it again. */
export function __resetAgentInfoForTests(): void {
  reportedFailure = false;
}
