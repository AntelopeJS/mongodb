import {
  exploreOrders,
  type Schedule,
} from "../skills/formal-query-index-rebuild/explore";

export const MAX_STEPS = 200;

export interface Counterexample {
  length: number;
  text: string;
}

export interface ScenarioExploration<Scenario, Run> {
  scenarios: readonly Scenario[];
  orders: number;
  rules: Record<string, (run: Run) => string[]>;
  findings: ReadonlySet<string>;
  run: (schedule: Schedule, scenario: Scenario) => Promise<Run>;
  traceLength: (run: Run) => number;
  describe: (run: Run, problems: string[], picks: number[]) => string;
}

export interface ExploredScenarios {
  counterexamples: Map<string, string>;
  orders: number;
  cut: number;
}

/** Explores every scenario and keeps, per rule, its shortest counterexample. */
export async function exploreScenarios<Scenario, Run>(
  spec: ScenarioExploration<Scenario, Run>,
): Promise<ExploredScenarios> {
  const shortest = new Map<string, Counterexample>();
  let orders = 0;
  let cut = 0;
  for (const scenario of spec.scenarios) {
    const explored = await exploreOrders(async (schedule) => {
      const run = await spec.run(schedule, scenario);
      for (const [rule, judge] of Object.entries(spec.rules)) {
        const problems = judge(run);
        const length = spec.traceLength(run);
        if (
          problems.length > 0 &&
          length < (shortest.get(rule)?.length ?? Infinity)
        ) {
          const picks = schedule.choices.map((choice) => choice.pick);
          shortest.set(rule, {
            length,
            text: spec.describe(run, problems, picks),
          });
        }
      }
    }, spec.orders);
    orders += explored.orders;
    cut += explored.exhausted ? 0 : 1;
    if ([...shortest.keys()].some((rule) => !spec.findings.has(rule))) {
      break;
    }
  }
  return {
    counterexamples: new Map(
      [...shortest].map(([rule, entry]) => [rule, entry.text]),
    ),
    orders,
    cut,
  };
}
