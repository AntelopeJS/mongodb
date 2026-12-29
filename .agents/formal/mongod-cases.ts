import { MongoMemoryServer } from "mongodb-memory-server-core";

import { SetOptions } from "../../src/config";
import { Connect, Disconnect } from "../../src/connection";
import { EXIT } from "./report";

const MONGODB_VERSION = "8.0.8";
const DATABASE = "formal";
const SHOWN = 4;
const SIGNALS = ["SIGINT", "SIGTERM", "SIGHUP"] as const;

export interface MongodCheck<Case, Outcome> {
  rules: readonly string[];
  findings: ReadonlySet<string>;
  cases: readonly Case[];
  summary: string;
  setup?: () => Promise<void> | void;
  teardown?: () => Promise<void> | void;
  run: (each: Case) => Promise<Outcome>;
  judge: (each: Case, outcome: Outcome) => [rule: string, problem: string] | undefined;
}

/**
 * Starts a mongod 8.0.8, connects the adapter, runs every case, stops the
 * server cleanly (also on SIGINT/SIGTERM/SIGHUP), and prints the rule report.
 */
export async function runMongodCases<Case, Outcome>(
  check: MongodCheck<Case, Outcome>,
): Promise<number> {
  let running: MongoMemoryServer | undefined;
  const stopServer = () => {
    void (running?.stop() ?? Promise.resolve()).finally(() =>
      process.exit(EXIT.tool),
    );
  };
  for (const signal of SIGNALS) {
    process.on(signal, stopServer);
  }
  const server = await MongoMemoryServer.create({
    binary: { version: MONGODB_VERSION },
  });
  running = server;
  const problems = new Map<string, string[]>();
  try {
    SetOptions({ url: server.getUri(), database: DATABASE });
    await Connect(server.getUri(), DATABASE);
    await check.setup?.();
    for (const each of check.cases) {
      const found = check.judge(each, await check.run(each));
      if (found) {
        problems.set(found[0], [...(problems.get(found[0]) ?? []), found[1]]);
      }
    }
  } finally {
    await check.teardown?.();
    await Disconnect();
    await server.stop();
    for (const signal of SIGNALS) {
      process.off(signal, stopServer);
    }
  }
  let changed = false;
  const holding: string[] = [];
  for (const rule of check.rules) {
    const found = problems.get(rule) ?? [];
    const isFinding = check.findings.has(rule);
    if (found.length > 0) {
      changed ||= !isFinding;
      const shown = found.slice(0, SHOWN).map((line) => `  => ${line}`);
      const more =
        found.length > SHOWN ? [`  ... and ${found.length - SHOWN} more`] : [];
      console.log(
        `${isFinding ? "finding" : "BROKEN"} ${rule}: ${found.length} of ${check.cases.length} cases\n${[...shown, ...more].join("\n")}`,
      );
    } else if (isFinding) {
      changed = true;
      console.log(`HOLDS ${rule}`);
    } else {
      holding.push(rule);
    }
  }
  if (holding.length > 0) {
    console.log(`holds ${holding.join(", ")} (${check.summary})`);
  }
  return changed ? EXIT.changed : EXIT.ok;
}
