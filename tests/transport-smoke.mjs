// Disposable PostgreSQL engine with the stock stream from examples/jetstream/setup.
import assert from "node:assert/strict";
import {createRequire} from "node:module";
import {fileURLToPath} from "node:url";

const {chromium} = createRequire(import.meta.url)(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL;
const admin = process.env.BATUTA_ADMIN_TOKEN;
assert(base && admin);
const browser = await chromium.launch({headless:true, channel:process.env.PLAYWRIGHT_CHANNEL});
try {
  const page = await browser.newPage({viewport:{width:390,height:844}});
  page.setDefaultTimeout(7000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  // Serve the current console files alongside a real engine on the same origin.
  await page.route(base + "/**", route => {
    const path = new URL(route.request().url()).pathname;
    if (!/^\/(?:[a-z]+\.(?:js|css))?$/.test(path)) return route.continue();
    return route.fulfill({path:fileURLToPath(new URL("../console" + (path === "/" ? "/index.html" : path), import.meta.url))});
  });
  const click = name => page.getByRole("button", {name, exact:true}).click();
  await page.goto(base + "/#/workers");
  await page.getByLabel("Token de acesso").fill(admin);
  await click("Entrar");
  await click("Configurar fila");
  await page.getByLabel("Fila", {exact:true}).fill("stock");
  await click("Continuar");
  await page.getByRole("radio", {name:/NATS JetStream/}).check();
  const stream = page.getByLabel("Stream existente");
  await stream.fill("WRONG");
  await click("Testar conexão");
  await page.getByText(/Confira o stream/).waitFor();
  await stream.fill("");
  await click("Testar conexão");
  await page.getByText("Conexão e assunto confirmados.").waitFor();
  assert.equal(await stream.inputValue(), "BATUTA_WORK");
  assert(await page.locator("dialog").evaluate(el => el.scrollWidth <= el.clientWidth));
  await click("Salvar transporte");
  await page.locator("dialog").waitFor({state:"hidden"});
  await page.locator("#app").getByText("batuta.work.stock", {exact:true}).waitFor();
  await page.setViewportSize({width:1320,height:900});
  await page.reload();
  await click("Configurar transporte");
  assert.equal(await stream.inputValue(),"BATUTA_WORK");
  await page.getByRole("radio", {name:/HTTP/}).first().check();
  await click("Salvar transporte");
  await page.locator("dialog").waitFor({state:"hidden"});
  await page.locator("#app").getByText(/Polling/, {exact:false}).first().waitFor();
  await click("Configurar transporte");
  await page.getByRole("radio", {name:/Restaurar/}).check();
  await click("Salvar transporte");
  await page.locator("dialog").waitFor({state:"hidden"});
  await page.getByRole("button",{name:"Configurar fila"}).waitFor();
  assert.deepEqual(errors,[]);
  console.log("PASS mobile and desktop transport editor, broker validation, persistence, HTTP and reset");
} finally {
  await browser.close();
}
