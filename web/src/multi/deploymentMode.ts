// Vite injects this constant at build time.
// CommonJS tests safely default to development mode.
declare const __SHARDRAFT_EVALUATOR_MODE__: boolean;

export const EVALUATOR_MODE =
  typeof __SHARDRAFT_EVALUATOR_MODE__ !== "undefined" &&
  __SHARDRAFT_EVALUATOR_MODE__;
