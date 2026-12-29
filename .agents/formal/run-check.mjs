import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, symlinkSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const TOOL_ERROR = 2;

/**
 * Compiles the formal skill folder containing `metaUrl` with the `src/` it
 * imports into a scratch folder and runs `check.ts` there, passing CLI
 * arguments through. Exits 0 when every rule matches SKILL.md, 1 when a rule
 * changed, and 2 when the check could not run.
 *
 * @param {string} metaUrl
 */
export async function runCheck(metaUrl) {
  const skill = path.dirname(fileURLToPath(metaUrl));
  const root = path.resolve(skill, "../../..");
  const out = mkdtempSync(path.join(tmpdir(), `${path.basename(skill)}-`));
  /** @type {import("node:child_process").ChildProcess | undefined} */
  let running;

  const finish = (/** @type {number} */ code) => {
    rmSync(out, { recursive: true, force: true });
    process.exit(code);
  };

  const stopOn = (
    /** @type {NodeJS.Signals} */ signal,
    /** @type {number} */ code,
  ) => {
    process.on(signal, () => {
      running?.kill(signal);
      finish(code);
    });
  };

  const run = (/** @type {string} */ command, /** @type {string[]} */ args) =>
    new Promise(/** @param {(code: number) => void} resolve */ (resolve) => {
      const child = spawn(command, args, { stdio: "inherit" });
      running = child;
      child.on("error", () => resolve(TOOL_ERROR));
      child.on("exit", (code) => resolve(code ?? TOOL_ERROR));
    });

  stopOn("SIGINT", 130);
  stopOn("SIGTERM", 143);
  stopOn("SIGHUP", 129);
  symlinkSync(
    path.join(root, "node_modules"),
    path.join(out, "node_modules"),
    "dir",
  );
  const tsc = createRequire(path.join(root, "package.json")).resolve(
    "typescript/bin/tsc",
  );
  const compiled = await run(process.execPath, [
    tsc,
    "-p",
    path.join(skill, "tsconfig.json"),
    "--outDir",
    out,
  ]);
  if (compiled !== 0) {
    console.error("tsc failed");
    finish(TOOL_ERROR);
  }
  const entry = path.join(out, path.relative(root, skill), "check.js");
  finish(await run(process.execPath, [entry, ...process.argv.slice(2)]));
}
