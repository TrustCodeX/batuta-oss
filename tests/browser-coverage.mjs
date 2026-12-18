import { writeFile } from "node:fs/promises";
import { basename, join } from "node:path";

const dir = process.env.BATUTA_COVERAGE_DIR;
let sample;

export async function startCoverage(page, test) {
  if (!dir) return;
  await page.coverage.startJSCoverage({resetOnNavigation:false});
  sample = {page, file:join(dir, basename(test, ".mjs")+".json")};
}

export async function finishCoverage() {
  if (!sample) return;
  const {page,file} = sample;
  const origin = new URL(process.env.BATUTA_URL).origin;
  const scripts = await page.coverage.stopJSCoverage();
  const modules = scripts.filter(s => s.url.startsWith(origin + "/assets/") && !s.url.endsWith("/telemetry.js"));
  if (!modules.length) throw new Error("No console JavaScript coverage in " + file);
  await writeFile(file,JSON.stringify(modules));
}
