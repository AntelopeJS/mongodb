import { parseArgs } from "node:util";
import fc from "fast-check";

import { Disconnect } from "../../../src/connection";
import { RunQuery } from "../../../src/implementations/database/query";
import type { QueryStage } from "../../../src/implementations/database/utils";
import { exploreScenarios, MAX_STEPS } from "../../formal/explore-scenarios";
import { connectFakeDatabase } from "../../formal/fake-server";
import { positiveInteger, reportRules, runMain } from "../../formal/report";
import type { Schedule } from "../formal-query-index-rebuild/explore";
import { actor, FOREIGN, HeldId, OWN, Store } from "./fake-collection";
import { describeError, fillerIds, type Outcome, RULES, type Run, type Scenario, scenarioArb } from "./rules";

const BOUNDS = {
  ci: { scenarios: 200, orders: 3000 },
  full: { scenarios: 400, orders: 8000 },
};
const DEFAULT_SEED = 135;
const SCHEMA = "formal";
const TABLE = "rows";

/** Rules the code breaks today; SKILL.md records each one. */
const FINDINGS: ReadonlySet<string> = new Set<keyof typeof RULES>(["DuplicateOnlyForForeignIdUnderDeletes"]);

/** The store each run puts here; the collection the code under test gets reads through to it. */
const server = { store: new Store() };

function insertStages(scenario: Scenario, writer: string, ids: string[]): QueryStage[] {
  return [
    { stage: "schema", options: { id: SCHEMA }, args: [] },
    { stage: "instance", options: { id: OWN }, args: [] },
    { stage: "table", options: { id: TABLE }, args: [] },
    {
      stage: "insert",
      options: { conflict: scenario.mode },
      args: [
        [...ids, ...(scenario.isLong ? fillerIds(writer) : [])].map((_id) => ({ _id, [writer]: true })),
      ],
    },
  ];
}

/** Runs `insert` against `store`; false when it was refused because a row holds the `_id`. */
async function insertUnlessHeld(store: Store, insert: () => void): Promise<boolean> {
  try {
    insert();
    return true;
  } catch (error) {
    if (error instanceof HeldId) {
      return false;
    }
    throw error;
  }
}

/** Runs `scenario` in the order `schedule` picks and returns what it left. */
async function runScenario(schedule: Schedule, scenario: Scenario): Promise<Run> {
  const store = new Store();
  server.store = store;
  for (const id of scenario.seeded) {
    store.rows.push({ _id: id, _instance: OWN, seed: true });
  }
  let steps = 0;
  store.step = async (apply) => {
    await schedule.step();
    steps += 1;
    if (steps > MAX_STEPS) {
      throw new Error(`more than ${MAX_STEPS} steps: a writer does not settle`);
    }
    return apply();
  };
  const outcomes: Outcome[] = scenario.writers.map((ids, at) => ({
    writer: `w${at + 1}`,
    ids,
    state: "waiting",
  }));
  const actors: Promise<void>[] = outcomes.map((outcome) =>
    actor.run(outcome.writer, () =>
      RunQuery(insertStages(scenario, outcome.writer, outcome.ids)).then(
        () => {
          outcome.state = "resolved";
        },
        (error: unknown) => {
          Object.assign(
            outcome,
            { state: "rejected" },
            describeError(error instanceof Error ? error : new Error(String(error))),
          );
        },
      ),
    ),
  );
  actors.push(
    (async () => {
      for (const id of scenario.deletes) {
        await schedule.step();
        store.remove(id, OWN);
        store.trace.push(`deleter: removes ${id}`);
      }
    })(),
    (async () => {
      for (const id of scenario.foreign) {
        await schedule.step();
        const inserted = await insertUnlessHeld(store, () =>
          store.insert({ _id: id, _instance: FOREIGN, foreign: true }),
        );
        if (inserted) {
          store.events.push({ kind: "foreign", id });
          store.trace.push(`other instance: inserts ${id}`);
        } else {
          store.trace.push(`other instance: inserts ${id}, refused: the _id is held`);
        }
      }
    })(),
  );
  await schedule.drain();
  return { scenario, store, outcomes };
}

function describeRun(run: Run, problems: string[], picks: number[]): string {
  const { scenario } = run;
  return [
    `picks [${picks.join(",")}]`,
    `${scenario.mode}${scenario.isLong ? ", long batches" : ""}; ${scenario.writers.map((ids, at) => `w${at + 1} inserts ${ids.join(",")}`).join("; ")}; rows held at the start: ${scenario.seeded.join(",") || "none"}`,
    ...run.store.trace,
    ...run.outcomes.map(
      (outcome) => `${outcome.writer}: ${outcome.state}${outcome.detail ? ` (${outcome.detail})` : ""}`,
    ),
    ...problems.map((problem) => `=> ${problem}`),
  ]
    .map((line) => `  ${line}`)
    .join("\n");
}

interface Options {
  scenarios: number;
  orders: number;
  seed: number;
}

function parseOptions(): Options {
  const { values } = parseArgs({
    options: {
      full: { type: "boolean", default: false },
      scenarios: { type: "string" },
      orders: { type: "string" },
      seed: { type: "string" },
    },
  });
  const bounds = values.full ? BOUNDS.full : BOUNDS.ci;
  return {
    scenarios: positiveInteger("--scenarios", values.scenarios, bounds.scenarios),
    orders: positiveInteger("--orders", values.orders, bounds.orders),
    seed: positiveInteger("--seed", values.seed, DEFAULT_SEED),
  };
}

async function main(): Promise<number> {
  const options = parseOptions();
  const scenarios = fc.sample(scenarioArb, {
    numRuns: options.scenarios,
    seed: options.seed,
  });
  await connectFakeDatabase({ collection: () => server.store });
  const { counterexamples, orders, cut } = await exploreScenarios({
    scenarios,
    orders: options.orders,
    rules: RULES,
    findings: FINDINGS,
    run: runScenario,
    traceLength: (run) => run.store.trace.length,
    describe: describeRun,
  });
  await Disconnect();
  return reportRules({
    rules: Object.keys(RULES),
    findings: FINDINGS,
    counterexamples,
    bounds: `${options.scenarios} scenarios, seed ${options.seed}: ${orders} orders, ${cut} scenarios cut at ${options.orders} orders`,
  });
}

runMain(main);
