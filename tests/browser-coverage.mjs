import { writeFile } from "node:fs/promises";
import { basename, join } from "node:path";

const dir = process.env.BATUTA_COVERAGE_DIR;
let sample;

export async function startCoverage(page, test) {
  if (!dir) return;
  page.on("requestfailed", request => {
    if (request.resourceType() === "script")
      console.error("Script load failed", new URL(request.url()).pathname, request.failure()?.errorText);
  });
  await page.coverage.startJSCoverage({resetOnNavigation:false});
  sample = {page, file:join(dir, basename(test, ".mjs")+".json")};
}

export async function finishCoverage() {
  if (!sample) return;
  const {page,file} = sample;
  const origin = new URL(process.env.BATUTA_URL).origin;
  const scripts = await page.coverage.stopJSCoverage();
  const modules = scripts.filter(s => s.url.startsWith(origin + "/assets/") && !s.url.endsWith("/telemetry.js"));
  // Leave the original navigation/test failure visible. The aggregate step
  // still rejects an incomplete suite even if the smoke test itself passed.
  if (!modules.length) {
    console.error("No console JavaScript coverage in " + file);
    return;
  }
  await writeFile(file,JSON.stringify(modules));
}
