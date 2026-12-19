// Only ship code positions from our own modules. Never serialize browser state.
export function sanitizedError(event, environment, release, origin) {
  const frames = [];
  for (const frame of event.exception?.values?.at(-1)?.stacktrace?.frames || []) {
    try {
      const url = new URL(frame.filename);
      if (url.origin !== origin || !/^\/assets\/[a-f0-9]{20}\/[\w-]+\.js$/.test(url.pathname)) continue;
      if (!Number.isSafeInteger(frame.lineno) || !Number.isSafeInteger(frame.colno)) continue;
      frames.push({ filename: url.pathname, lineno: frame.lineno, colno: frame.colno, in_app: true });
    } catch { /* anonymous script */ }
  }
  if (!frames.length) return null;
  return {
    event_id: event.event_id, timestamp: event.timestamp, platform: "javascript",
    level: "error", environment, release,
    exception: { values: [{ type: "ConsoleError", value: "Unhandled browser exception", stacktrace: { frames } }] },
  };
}
