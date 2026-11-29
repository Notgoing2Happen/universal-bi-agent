/**
 * Delivering a relay query's result to the platform (2026-11-29).
 *
 * The sidecar posts each relay query's result back to the platform. When that post failed (on 2026-11-29 a connection that
 * did not open within undici's 10 s connect timeout), the sidecar posted the post's own error as the query's result: the
 * platform saw `{"error":"fetch failed"}` from the agent instead of the 413 that sends a big file's question to the
 * agent's engine, and the question failed. A failed delivery is not the query's answer: deliverResult sends the same
 * result again, and only the query itself failing on this machine is reported as its error.
 */
export interface DeliveryOptions {
  /** Waits between attempts, in ms: one attempt more than there are waits. */
  waits?: number[];
  sleep?: (ms: number) => Promise<void>;
  onRetry?: (attempt: number, err: Error, waitMs: number) => void;
}

export const DEFAULT_DELIVERY_WAITS_MS = [1000, 3000];

/** Run `post` until it succeeds, or throw its last error once the waits run out. Returns the attempts it took. */
export async function deliverResult(post: () => Promise<void>, options: DeliveryOptions = {}): Promise<number> {
  const waits = options.waits ?? DEFAULT_DELIVERY_WAITS_MS;
  const sleep = options.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  for (let attempt = 0; ; attempt++) {
    try {
      await post();
      return attempt + 1;
    } catch (e) {
      if (attempt >= waits.length) throw e;
      options.onRetry?.(attempt + 1, e as Error, waits[attempt]);
      await sleep(waits[attempt]);
    }
  }
}
