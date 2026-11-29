/**
 * Universal BI Agent Core Package
 *
 * Shared logic for both the CLI agent and the Tauri desktop app.
 * This package has NO database (Prisma) dependency — it works
 * entirely with local files and network calls.
 *
 * Provides:
 * - Config management for ~/.universal-bi/config.json
 * - Local state tracking for file sync deduplication
 * - HTTP uploader with retry logic
 * - File watcher with chokidar
 * - IPC server for Tauri sidecar communication
 * - Schema cache for local Universal Schema concepts
 * - Data bridge for local file → API migration
 */

// Config management
export {
  loadConfig,
  saveConfig,
  initConfig,
  addWatchFolder,
  removeWatchFolder,
  getConfigDir,
  getConfigFile,
  type AgentConfig,
  type WatchFolder,
} from './config';

// State tracking
export {
  loadState,
  saveState,
  computeFileHash,
  hasFileChanged,
  recordSync,
  removeFileState,
  getFileState,
  getStateSummary,
  canonicalPathKey,
  dedupeFiles,
  type FileState,
  type AgentState,
} from './state';

// Uploader
export {
  uploadFile,
  syncDirectory,
  notifyFileDeletion,
  type UploadResult,
} from './uploader';

// Watcher
export {
  startWatching,
  stopWatching,
  setWatcherEventCallback,
  type WatcherEventCallback,
} from './watcher';

// IPC Server (for Tauri sidecar)
export {
  startIpcServer,
  registerHandler,
  getHandler,
  sendEvent,
  setEventSender,
  type IpcHandler,
  type IpcRequest,
  type IpcResponse,
  type IpcNotification,
} from './ipc-server';

// Schema Cache
export {
  loadSchemaCache,
  saveSchemaCache,
  getCachedConcepts,
  cacheConcepts,
  type SchemaCacheEntry,
} from './schema-cache';

// Query Server (serves local file data to platform)
export {
  startQueryServer,
  stopQueryServer,
} from './query-server';

// Data Bridge (local transform pipeline)
export {
  resolveColumnNames,
  transformRows,
  type BridgePlanItem,
  type ImportTag,
} from './bridge';

// Shared parser primitives (canonical source of truth — Phase 1)
export {
  normalizeColumnName,
  parseCsvLine,
} from './parsers';

// Version accessor (canonical source of truth — version fix, 2026-06-07)
export {
  getAgentVersion,
  __resetAgentVersionCacheForTests,
} from './version';

// DuckDB engine (Phase 3 — local SQL over large passthrough files)
export {
  findDuckdbBinary,
  isDuckdbAvailable,
  enginesDir,
  compileSpecToSql,
  runDuckdbJson,
  runSpec,
} from './duckdb-engine';
// Engine acquisition (Phase 0 — bundle-discovery + policy-gated lazy download)
export {
  ensureDuckdbBinary,
  acquireInBackground,
  nativeEngineAllowed,
  duckdbAssetForPlatform,
} from './engine-acquire';
export type {
  QuerySpec,
  SpecAggregation,
  SpecFilter,
  SpecDateTrunc,
  SpecOrder,
} from './query-spec';

// Parsed-file cache (Phase 1)
export { getOrLoadParsedRows, invalidateFileCache } from './file-cache';

// Relay result delivery: a failed post is sent again, never replaced by its own error (2026-11-29)
export { deliverResult, DEFAULT_DELIVERY_WAITS_MS } from './relay-delivery';

// What the agent says about itself on every connect and poll (2026-11-29, v0.1.61)
export {
  agentInfoHeaders,
  agentCapabilities,
  AGENT_VERSION_HEADER,
  AGENT_CAPABILITIES_HEADER,
  __resetAgentInfoForTests,
} from './agent-info';
export type { AgentCapabilities } from './agent-info';
