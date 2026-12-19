import assert from "node:assert/strict";
import { chromium } from "playwright";

// Only run against a disposable local console with this public test DSN.
// Intercept every non-local request. No data goes to an external collector.
const base = new URL(process.env.BATUTA_ERROR_TEST_URL);
assert.equal(base.hostname, "127.0.0.1");
const browser = await chromium.launch({channel: process.env.PLAYWRIGHT_CHANNEL || "chromium"});
try {
  const page = await browser.newPage();
  const envelopes = [];
  await page.route("**/*", async route => {
    const req = route.request();
    const url = new URL(req.url());
    if (url.origin === base.origin) {
      if (/\/app\.js$/.test(url.pathname)) {
        return route.fulfill({contentType:"application/javascript",
          body:'setTimeout(() => { throw new Error("SECRET"); }, 10);'});
      }
      return route.continue();
    }
    if (url.hostname !== "o0.ingest.us.sentry.io") return route.abort();
    if (req.method() === "POST") envelopes.push(req.postData());
    await route.fulfill({body:"{}",headers:{"Access-Control-Allow-Origin":"*"}});
  });
  const response = await page.goto(base.href+"?code=SECRET");
  assert.match(response.headers()["content-security-policy"], /connect-src 'self' https:\/\/o0\.ingest\.us\.sentry\.io;/);
  for (let i=0; i<50 && !envelopes.length; i++) await page.waitForTimeout(100);
  assert.equal(envelopes.length,1,"expected a captured browser error");
  assert.ok(!envelopes[0].includes("SECRET"));
  const event = JSON.parse(envelopes[0].split("\n")[2]);
  assert.equal(event.environment,"test");
  assert.equal(event.release,process.env.BATUTA_VERSION || "dev");
  assert.ok(event.exception.values[0].stacktrace.frames.some(f => f.filename.endsWith("/app.js")));
  assert.equal(event.request,undefined);
  assert.equal(event.user,undefined);
  console.log("Sanitized browser envelope received");
} finally {
  await browser.close();
}
