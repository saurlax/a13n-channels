import { spawnSync } from "node:child_process";
import { copyFileSync, mkdtempSync, realpathSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { build } from "vite";

const browser = process.env.A13N_TEST_BROWSER;
const consoleModules = process.env.A13N_CONSOLE_NODE_MODULES;
const fixture = process.argv[2] ?? "messages";
if (!["messages", "routes"].includes(fixture)) throw Error(`Unknown browser fixture ${fixture}.`);
if (!browser || !consoleModules) {
  throw Error("Set A13N_TEST_BROWSER to a Chromium executable and A13N_CONSOLE_NODE_MODULES to the Console node_modules directory.");
}

const tempRoot = realpathSync(tmpdir());
const root = mkdtempSync(join(tempRoot, `a13n-${fixture}-browser-`));
const modulesLink = join(root, "node_modules");
let linked = false;
function fixtureFile(name) {
  return fileURLToPath(new URL(name, import.meta.url));
}
try {
  symlinkSync(realpathSync(consoleModules), modulesLink, process.platform === "win32" ? "junction" : "dir");
  linked = true;
  for (const name of [`${fixture}.fixture.jsx`, "console-fixture.jsx"]) {
    copyFileSync(fixtureFile(name), join(root, name));
  }
  writeFileSync(join(root, "index.html"), `<!doctype html><html><head>
    <meta name="viewport" content="width=device-width,initial-scale=1">
    <style>
      :root {
        --a13n-text-xl: 17px; --a13n-text-md: 14px; --a13n-text-sm: 13px; --a13n-text-xs: 12px;
        --a13n-surface: #f2f4f7; --a13n-canvas: #fff; --a13n-border: #e2e8f0;
      }
      body { margin: 0; }
      [data-slot="sidebar-inset"] { height: 100vh; display: flex; flex-direction: column; min-width: 0; }
      #main-content { flex: 1; min-height: 0; min-width: 0; }
    </style>
    </head><body><div id="root"></div><script type="module" src="./${fixture}.fixture.jsx"></script></body></html>`);
  await build({
    configFile: false,
    logLevel: "error",
    root,
    base: "./",
    resolve: { alias: {
      "@a13n/console": join(root, "console-fixture.jsx"),
      "@channels-entry": fixtureFile("../../src/a13n_channels/static/index.js"),
      "@channels-style.css": fixtureFile("../../src/a13n_channels/static/index.css"),
    } },
  });
  const result = spawnSync(browser, [
    "--headless=new", "--disable-gpu", "--no-first-run", "--disable-background-networking",
    "--allow-file-access-from-files", "--dump-dom", "--virtual-time-budget=30000", "--window-size=820,700",
    `--user-data-dir=${join(root, "browser")}`, pathToFileURL(join(root, "dist", "index.html")).href,
  ], { encoding: "utf8", timeout: 45000, windowsHide: true });
  if (result.error) throw result.error;
  if (result.status !== 0 || !result.stdout.includes('data-smoke="passed"')) {
    const reason = result.stdout.match(/data-reason="([^"]+)"/)?.[1];
    throw Error(reason ?? result.stderr ?? "Browser fixture did not complete.");
  }
  console.log(`${fixture} browser regressions passed.`);
} finally {
  if (dirname(realpathSync(root)) !== tempRoot) throw Error("Unexpected browser fixture path.");
  if (linked) unlinkSync(modulesLink);
  rmSync(root, { recursive: true, force: true });
}

