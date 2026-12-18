import test from "node:test";
import assert from "node:assert/strict";
import { sanitizedError } from "../console/errors.mjs";

test("reported exceptions only carry local asset positions and build metadata", () => {
  const origin = "https://console.example";
  const path = "/assets/0123456789abcdefabcd/app.js";
  const frame = { filename: origin + path + "?token=SECRET#SECRET", lineno: 5, colno: 7, vars: {token:"SECRET"} };
  const frames = [frame, {...frame,filename:"https://other.example"+path}, {...frame,filename:origin+"/api/auth/callback"}, {}];
  const raw = { release:"SECRET", request:{cookies:"SECRET"}, user:{name:"SECRET"}, breadcrumbs:["SECRET"],
    exception:{values:[{value:"SECRET",stacktrace:{frames}}]} };
  const clean = sanitizedError(raw,"production","v1.0.0",origin);
  assert.equal(clean.release,"v1.0.0");
  assert.equal(clean.environment,"production");
  assert.ok(!JSON.stringify(clean).includes("SECRET"));
  assert.deepEqual(clean.exception.values[0].stacktrace.frames,[{filename:path,lineno:5,colno:7,in_app:true}]);
  assert.equal(sanitizedError({}, "production", "v1.0.0", origin),null);
});
