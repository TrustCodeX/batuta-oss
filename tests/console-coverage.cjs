// Combine V8 ranges across page loads and smoke scripts before counting lines.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const convert = require("v8-to-istanbul");
const coverage = require("istanbul-lib-coverage").createCoverageMap({});
const [dir,out] = process.argv.slice(2);

async function summarize() {
  const root = path.resolve(__dirname,"../console");
  const modules = new Set(fs.readdirSync(root).filter(f => f.endsWith(".js")));
  const seen = new Set();
  const files = fs.readdirSync(dir).filter(f => f.endsWith(".json"));
  assert.equal(files.length,10,"Incomplete browser suite");
  for (const file of files) {
    for (const row of JSON.parse(fs.readFileSync(path.join(dir,file),"utf8"))) {
      const name = path.basename(new URL(row.url).pathname);
      if (!modules.has(name)) continue;
      const src = path.join(root,name);
      assert.ok(row.source === fs.readFileSync(src,"utf8"),"Different deployed source for "+name);
      const v = convert(src,0,{source:row.source});
      await v.load();
      v.applyCoverage(row.functions);
      coverage.merge(v.toIstanbul());
      seen.add(name);
    }
  }
  assert.deepEqual(seen,modules,"Missing console modules");
  const {covered,total} = coverage.getCoverageSummary().lines;
  assert.ok(total > 0,"Empty browser report");
  const lines = {covered,total,pct:Number((100*covered/total).toFixed(2))};
  fs.writeFileSync(out,JSON.stringify({schema:"platform-coverage/1", name:"console",
    tool:"playwright-v8",sha:process.env.GITHUB_SHA,ref:process.env.GITHUB_REF,
    lines,branches:null,fail_under:85.81}));
  console.log("console",lines);
}
summarize().catch(e => {console.error(e); process.exitCode=1;});
