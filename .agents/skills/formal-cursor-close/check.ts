import { parseArgs } from "node:util";

import { Disconnect } from "../../../src/connection";
import { CloseCursor, ReadCursor } from "../../../src/implementations/database/query";
import type { QueryStage } from "../../../src/implementations/database/utils";
import { AllowSchemaInitializations, StartSchemaInitialization } from "../../../src/schema-initialization";
import { exploreScenarios, MAX_STEPS } from "../../formal/explore-scenarios";
import { connectFakeDatabase } from "../../formal/fake-server";
import { positiveInteger, reportRules, runMain } from "../../formal/report";
import type { Schedule } from "../formal-query-index-rebuild/explore";
import { FakeCollection, Server } from "./fake-driver";
import { type Call, type Limits, RULES, type Run, type Scenario, scenarios } from "./rules";

const BOUNDS = {
  ci: { limits: { items: 3, changeItems: 2, reads: 3 }, orders: 20000 },
  full: { limits: { items: 5, changeItems: 3, reads: 4 }, orders: 200000 },
};
const SCHEMA = "formal";
let requests = 7300;

/** Rules the code breaks today; SKILL.md records each one. */
const FINDINGS: ReadonlySet<string> = new Set<keyof typeof RULES>();

/** The server each run puts here; the collection the code under test gets reads through to it. */
const world = { server: new Server({ kind: "table", items: 0, batchSize: 1 }) };

function readStages(scenario: Scenario): QueryStage[] {
  const stages: QueryStage[] = [
    { stage: "schema", options: { id: SCHEMA }, args: [] },
    { stage: "instance", options: { id: "tenant" }, args: [] },
    { stage: "table", options: { id: "rows" }, args: [] },
  ];
  return scenario.kind === "changes" ? [...stages, { stage: "changes", args: [] }] : stages;
}

/** Waits for `pending` and records on `call` how it settled. */
async function settle(call: Call, pending: Promise<unknown>): Promise<void> {
  try {
    await pending;
    call.state = "resolved";
  } catch (error) {
    call.state = "rejected";
    call.detail = error instanceof Error ? error.message : String(error);
  }
}

/** Runs `scenario` in the order `schedule` picks and returns what it left. */
async function runScenario(schedule: Schedule, scenario: Scenario): Promise<Run> {
  requests += 1;
  const request = requests;
  const server = new Server(scenario);
  world.server = server;
  let steps = 0;
  server.step = async (apply) => {
    await schedule.step();
    steps += 1;
    if (steps > MAX_STEPS) {
      server.trace.push(`server: more than ${MAX_STEPS} steps, so it answers nothing more`);
      return new Promise<never>(() => {});
    }
    return apply();
  };
  const calls: Call[] = [];
  const stages = readStages(scenario);
  StartSchemaInitialization(SCHEMA, () => schedule.step());
  void (async () => {
    for (let read = 1; read <= scenario.reads && !server.closeCalled; read += 1) {
      const call: Call = { name: `read ${read}`, state: "waiting" };
      calls.push(call);
      const reading = ReadCursor(request, stages);
      await settle(call, reading);
      const batch = call.state === "resolved" ? await reading : [];
      if (batch.length === 0) {
        return;
      }
    }
  })();
  void (async () => {
    for (let close = 1; close <= scenario.closes; close += 1) {
      const call: Call = { name: `close ${close}`, state: "waiting" };
      calls.push(call);
      await schedule.step();
      server.closeCalled = true;
      server.trace.push(`caller: close ${close} is called`);
      await settle(call, CloseCursor(request));
    }
  })();
  void (async () => {
    for (let event = 0; event < (scenario.kind === "changes" ? scenario.items : 0); event += 1) {
      await schedule.step();
      server.event();
    }
  })();
  await schedule.drain();
  return { scenario, server, calls };
}

function describeRun(run: Run, problems: string[], picks: number[]): string {
  const { scenario } = run;
  const source =
    scenario.kind === "table"
      ? `table of ${scenario.items} rows, batches of ${scenario.batchSize}`
      : `change stream, ${scenario.items} events arrive`;
  return [
    `picks [${picks.join(",")}]`,
    `${source}; up to ${scenario.reads} reads, ${scenario.closes} closes`,
    ...run.server.trace,
    ...run.calls.map((call) => `${call.name}: ${call.state}${call.detail ? ` (${call.detail})` : ""}`),
    ...problems.map((problem) => `=> ${problem}`),
  ]
    .map((line) => `  ${line}`)
    .join("\n");
}

interface Options {
  limits: Limits;
  orders: number;
}

function parseOptions(): Options {
  const { values } = parseArgs({
    options: {
      full: { type: "boolean", default: false },
      orders: { type: "string" },
    },
  });
  const bounds = values.full ? BOUNDS.full : BOUNDS.ci;
  return {
    limits: bounds.limits,
    orders: positiveInteger("--orders", values.orders, bounds.orders),
  };
}

async function main(): Promise<number> {
  const options = parseOptions();
  const all = scenarios(options.limits);
  await connectFakeDatabase({
    collection: () => new FakeCollection(world.server),
  });
  AllowSchemaInitializations();
  const { counterexamples, orders, cut } = await exploreScenarios({
    scenarios: all,
    orders: options.orders,
    rules: RULES,
    findings: FINDINGS,
    run: runScenario,
    traceLength: (run) => run.server.trace.length,
    describe: describeRun,
  });
  await Disconnect();
  return reportRules({
    rules: Object.keys(RULES),
    findings: FINDINGS,
    counterexamples,
    bounds: `${all.length} scenarios: ${orders} orders, ${cut} scenarios cut at ${options.orders} orders`,
  });
}

runMain(main);
