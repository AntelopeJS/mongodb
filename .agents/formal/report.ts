export const EXIT = { ok: 0, changed: 1, tool: 2 } as const;

export function positiveInteger(
  flag: string,
  given: string | undefined,
  fallback: number,
): number {
  if (given === undefined) {
    return fallback;
  }
  const value = Number(given);
  if (!/^\d+$/.test(given) || !Number.isSafeInteger(value) || value < 1) {
    throw new Error(`${flag} takes a positive integer, got ${given}`);
  }
  return value;
}

export interface RuleReport {
  rules: readonly string[];
  findings: ReadonlySet<string>;
  counterexamples: ReadonlyMap<string, string>;
  bounds: string;
  complete?: boolean;
}

export function reportRules(report: RuleReport): number {
  const { rules, findings, counterexamples, bounds } = report;
  const complete = report.complete ?? true;
  const broken = [...counterexamples.keys()].filter(
    (rule) => !findings.has(rule),
  );
  const holding: string[] = [];
  const unjudged: string[] = [];
  let changed = broken.length > 0;
  for (const rule of rules) {
    const found = counterexamples.get(rule);
    const isFinding = findings.has(rule);
    if (found !== undefined) {
      console.log(`${isFinding ? "finding" : "BROKEN"} ${rule}\n${found}`);
    } else if (!complete) {
      unjudged.push(rule);
    } else if (broken.length === 0 && isFinding) {
      changed = true;
      console.log(`HOLDS ${rule}`);
    } else if (broken.length === 0) {
      holding.push(rule);
    }
  }
  if (holding.length > 0) {
    console.log(`holds ${holding.join(", ")} (${bounds})`);
  }
  if (unjudged.length > 0) {
    console.log(
      `not judged ${unjudged.join(", ")} (stopped at the first broken rule, ${bounds})`,
    );
  }
  return changed ? EXIT.changed : EXIT.ok;
}

export function runMain(main: () => Promise<number>): void {
  let judged = false;
  process.on("exit", () => {
    if (!judged) {
      process.exitCode = EXIT.tool;
    }
  });
  main().then(
    (code) => {
      judged = true;
      process.exit(code);
    },
    (error: unknown) => {
      console.error(error);
      process.exit(EXIT.tool);
    },
  );
}
