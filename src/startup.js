// Start-up waits: the broker, the stream or the topic may come up after the connector (common when they start
// together). A step is retried every 5 s for up to STARTUP_TIMEOUT_S; an error that waiting will not fix (credentials,
// permissions) stops the start at once with a message that names the settings to look at.
export async function untilReady(what, fn, { startupTimeoutMs, signal, log, hint, isPermanent }) {
  const startedAt = Date.now();
  for (;;) {
    try {
      return await fn();
    } catch (err) {
      if (signal?.aborted) throw err;
      if (isPermanent(err)) throw new Error(`${what}: ${err.type || err.name}: ${err.message} (${hint})`);
      if (startupTimeoutMs && Date.now() - startedAt > startupTimeoutMs) {
        throw new Error(`${what}: still failing after ${startupTimeoutMs / 1000} s (STARTUP_TIMEOUT_S): ${err.type || err.message}`);
      }
      log(`waiting for ${what}: ${err.type || err.message}; retrying in 5 s`);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
}
