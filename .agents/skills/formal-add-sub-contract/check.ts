import { parseArgs } from "node:util";
import { ValueProxy } from "@antelopejs/interface-database";
import type { StagedObject } from "@antelopejs/interface-database/common";
import { Schema } from "@antelopejs/interface-database/schema";

import { GetDatabase } from "../../../src/connection";
import { RunQuery } from "../../../src/implementations/database/query";
import { runMongodCases } from "../../formal/mongod-cases";
import { positiveInteger, runMain } from "../../formal/report";
import { type Operation, reference, type Type, TYPES, type Value } from "./reference";
import { draw } from "./values";

const BOUNDS = { ci: 4, full: 8 };
const DEFAULT_SEED = 119;
const SCHEMA = "formal";
const INSTANCE = "tenant";
const TABLE = "rows";
const RECEIVER_KINDS = ["field", "constant", "let"] as const;
const OPERAND_KINDS = ["field", "constant"] as const;

interface Row {
  _id: string;
  recv: Value;
  operand: Value;
}

/** The document the case stores, which the query reads. */
interface StoredRow extends Row {
  _instance: string;
}

/** What the `map` of a case answers: one row holding its `answer`. */
interface Answers extends Array<{ answer: Value }> {
  0: { answer: Value };
}

function isAnswers<Rows>(rows: Rows): rows is Rows & Answers {
  return Array.isArray(rows) && rows.length === 1;
}

interface Case {
  operation: Operation;
  receiverKind: (typeof RECEIVER_KINDS)[number];
  receiverType: Type;
  operandKind: (typeof OPERAND_KINDS)[number];
  operandType: Type;
  receiver: Value;
  operand: Value;
}

/** `add` and `sub` of a proxy with the operands the contract types forbid too, as an untyped caller sends them. */
interface Arithmetic {
  add(operand: Value | StagedObject): StagedObject;
  sub(operand: Value | StagedObject): StagedObject;
}

/** Rules the code breaks today; SKILL.md records each one. */
const FINDINGS: ReadonlySet<string> = new Set<(typeof RULES)[number]>([
  "OutsideContractNeverFailsPipeline",
]);

const RULES = ["AnswersContract", "NeverFailsPipeline", "OutsideContractNeverFailsPipeline"] as const;

const schema = new Schema<{ rows: Row }>(SCHEMA, { [TABLE]: { fields: {}, indexes: {} } });

function describeValue(value: Value): string {
  return value instanceof Date ? `Date(${value.getTime()})` : JSON.stringify(value);
}

function describeCase(each: Case): string {
  const receiver = `${each.receiverKind} ${each.receiverType} ${describeValue(each.receiver)}`;
  const operand = `${each.operandKind} ${each.operandType} ${describeValue(each.operand)}`;
  return `${each.operation}: receiver ${receiver}, operand ${operand}`;
}

/** The stages of the query that applies the operation to the case's receiver and operand. */
function buildStages(each: Case) {
  return schema
    .instance(INSTANCE)
    .table(TABLE)
    .map((row) => {
      const field = row.key("recv");
      const receiver = {
        field: () => field,
        constant: () => ValueProxy.constant(each.receiver),
        let: () => field.default(each.receiver),
      }[each.receiverKind]();
      const operand = each.operandKind === "field" ? row.key("operand") : each.operand;
      const arithmetic: Arithmetic = receiver;
      return { answer: arithmetic[each.operation](operand) };
    })
    .build();
}

/** What the case answers: the value, or the failure the server or the translation raised. */
async function run(each: Case): Promise<{ value: Value } | { failure: string }> {
  const database = await GetDatabase();
  await database
    .collection<StoredRow>(`${SCHEMA}__${TABLE}`)
    .replaceOne(
      { _id: "row" },
      { _instance: INSTANCE, recv: each.receiver, operand: each.operand },
      { upsert: true },
    );
  try {
    const rows = await RunQuery(buildStages(each));
    if (!isAnswers(rows)) {
      return { failure: `the query answered ${JSON.stringify(rows)}` };
    }
    return { value: rows[0].answer };
  } catch (error) {
    return { failure: error instanceof Error ? error.message : String(error) };
  }
}

function pairs(valuesPerType: number, seed: number): [Case["receiverType"], Case["operandType"], Value, Value][] {
  const drawAll = (from: number) => Object.fromEntries(TYPES.map((type) => [type, draw(type, valuesPerType, from)]));
  const receivers = drawAll(seed);
  const operands = drawAll(seed + 1);
  return TYPES.flatMap((receiverType) =>
    TYPES.flatMap((operandType) =>
      receivers[receiverType].map((receiver, at): [Type, Type, Value, Value] => [
        receiverType,
        operandType,
        receiver,
        operands[operandType][at],
      ]),
    ),
  );
}

/** Every operation on every receiver kind and operand kind, over each pair of drawn types. */
function cases(valuesPerType: number, seed: number): Case[] {
  const chosen = pairs(valuesPerType, seed);
  return (["add", "sub"] as const).flatMap((operation) =>
    RECEIVER_KINDS.flatMap((receiverKind) =>
      OPERAND_KINDS.flatMap((operandKind) =>
        chosen.map(([receiverType, operandType, receiver, operand]) => ({
          operation,
          receiverKind,
          receiverType,
          operandKind,
          operandType,
          receiver,
          operand,
        })),
      ),
    ),
  );
}

function judge(each: Case, outcome: Awaited<ReturnType<typeof run>>): [rule: string, problem: string] | undefined {
  const expected = reference(each.operation, each.receiver, each.operand);
  if (expected === undefined) {
    return "failure" in outcome
      ? ["OutsideContractNeverFailsPipeline", `${describeCase(each)} fails the pipeline: ${outcome.failure}`]
      : undefined;
  }
  if ("failure" in outcome) {
    return ["NeverFailsPipeline", `${describeCase(each)} fails the pipeline: ${outcome.failure}`];
  }
  return describeValue(outcome.value) === describeValue(expected)
    ? undefined
    : ["AnswersContract", `${describeCase(each)} answers ${describeValue(outcome.value)}, the contract says ${describeValue(expected)}`];
}

async function main(): Promise<number> {
  const { values } = parseArgs({
    options: {
      full: { type: "boolean", default: false },
      values: { type: "string" },
      seed: { type: "string" },
    },
  });
  const valuesPerType = positiveInteger("--values", values.values, values.full ? BOUNDS.full : BOUNDS.ci);
  const seed = positiveInteger("--seed", values.seed, DEFAULT_SEED);
  const all = cases(valuesPerType, seed);
  return runMongodCases({
    rules: RULES,
    findings: FINDINGS,
    cases: all,
    summary: `${all.length} cases, seed ${seed}, ${valuesPerType} values per type`,
    run,
    judge,
  });
}

runMain(main);
