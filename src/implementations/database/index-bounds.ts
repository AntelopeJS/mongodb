import { BSON, type Document } from "mongodb";
import type { QueryStage } from "@antelopejs/interface-database/common";

import { DeclaredIndexFields } from "./schema";
import {
  type DecodedOperand,
  INSTANCE_FIELD,
  isDocument,
  isString,
  ownEntry,
  PRIMARY_KEY,
} from "./utils";

type RangeBound = QueryStage<"between">["args"][number];

const NOT_A_STRING = { $not: { $gte: "" } };

const IS_DEFAULT_INSTANCE = { $lte: [`$${INSTANCE_FIELD}`, null] };

const MOST_STAGES_OF_RANGE = 2;

const BOUND_TYPES: ((bound: RangeBound) => boolean)[] = [
  (bound) => bound instanceof Date,
  (bound) => isString(bound),
  (bound) => Number.isFinite(bound),
];

/**
 * The native filter that lets an index serve a range of `field` between two constants. It matches each
 * row of the range, and also a list with one value from `low` up and one below `high`, so the range
 * stays to be checked. Undefined unless both bounds are dates, strings or finite numbers: a native
 * filter only reads the values of the type of its bound.
 */
export function RangeBounds(
  field: string,
  low: RangeBound,
  high: RangeBound,
): Document | undefined {
  return BOUND_TYPES.some((isOfType) => isOfType(low) && isOfType(high))
    ? { [field]: { $gte: low, $lt: high } }
    : undefined;
}

/**
 * A value that an index and an expression compare alike, but for what each does with a list. `null` is
 * none: an index holds it for a missing field too, which an expression tells apart.
 */
type Constant = string | number | boolean | Date;

/** A native filter, and the expression it reads its field from. */
interface OperandFilter {
  operand: DecodedOperand;
  filter: Document;
}

/** A field of the row, as a predicate (`$$ROOT.at`) or a list of keys (`$at`) reads it. */
const ROW_FIELD = /^\$(?:\$ROOT\.)?([^$].*)$/;

/** The text that starts every match of a pattern, without a last character that a quantifier may drop. */
const LITERAL_PREFIX = /^\^([\w :@/-]+)(?![*?+{])/;

/** What lets a pattern match without its prefix: an alternation, or a group that sets flags. */
const OPTIONAL_PREFIX = /\||\(\?/;

/** The largest filter sent beside its expression. A command holds 16 MB. */
const MOST_BYTES_OF_FILTER = 2 ** 22;

function isList(value: DecodedOperand): value is DecodedOperand[] {
  return Array.isArray(value);
}

function isExpression(
  value: DecodedOperand,
): value is Record<string, DecodedOperand> {
  return isDocument(value) && !isList(value) && !(value instanceof Date);
}

function operandOf(expression: DecodedOperand, operator: string) {
  return isExpression(expression) ? ownEntry(expression, operator) : undefined;
}

function operandsOf(
  expression: DecodedOperand,
  operator: string,
): DecodedOperand[] {
  const operand = operandOf(expression, operator);
  return isList(operand) ? operand : [];
}

function isConstant(value: unknown): value is Constant {
  return (
    isString(value) ||
    typeof value === "boolean" ||
    Number.isFinite(value) ||
    value instanceof Date
  );
}

/** The constant that `operand` holds, or undefined for an expression and for any other value. */
function constantOf(operand: DecodedOperand): Constant | undefined {
  if (isString(operand) && operand.startsWith("$")) {
    return undefined;
  }
  const value =
    isExpression(operand) && "$literal" in operand ? operand.$literal : operand;
  return isConstant(value) ? value : undefined;
}

function OneOfKeys(expression: DecodedOperand): OperandFilter | undefined {
  const [operand, list] = operandsOf(expression, "$in");
  const keys = isList(list) ? list.map(constantOf) : [undefined];
  return keys.includes(undefined)
    ? undefined
    : { operand, filter: { $in: keys } };
}

/** The filter of a field compared after its default, when the rows that take the default do not match. */
function EqualNotDefault(
  expression: DecodedOperand,
): OperandFilter | undefined {
  const [value, other] = operandsOf(expression, "$eq");
  const [operand, fallback] = operandsOf(value, "$ifNull");
  const keys = [other, fallback].map(constantOf);
  const [key, byDefault] = keys;
  const mayBeDefault =
    keys.includes(undefined) ||
    key === byDefault ||
    keys.every((date) => date instanceof Date);
  return mayBeDefault ? undefined : { operand, filter: { $eq: key } };
}

function StartsWith(expression: DecodedOperand): OperandFilter | undefined {
  const [, match] = operandsOf(expression, "$cond");
  const search = operandOf(match, "$regexMatch");
  const regex = operandOf(search, "regex");
  if (!isString(regex) || OPTIONAL_PREFIX.test(regex)) {
    return undefined;
  }
  const prefix = LITERAL_PREFIX.exec(regex)?.[1];
  return prefix === undefined
    ? undefined
    : { operand: operandOf(search, "input"), filter: { $regex: `^${prefix}` } };
}

const FILTER_READERS = [OneOfKeys, EqualNotDefault, StartsWith];

function filterOf(
  expression: DecodedOperand,
  fields: string[],
): Document | undefined {
  for (const readFilter of FILTER_READERS) {
    const { operand, filter } = readFilter(expression) ?? {};
    const field = isString(operand) ? ROW_FIELD.exec(operand)?.[1] : undefined;
    if (field !== undefined && fields.includes(field)) {
      return { [field]: filter };
    }
  }
  return undefined;
}

function conditionsOf(expression: DecodedOperand): DecodedOperand[] {
  const conditions = operandsOf(expression, "$and");
  return conditions.length > 0
    ? conditions.flatMap(conditionsOf)
    : [expression];
}

/**
 * The native filter that lets an index of the table serve a predicate MongoDB runs on each row: a
 * field in a constant list, a field with a default that equals another constant, or a pattern that
 * starts with a literal prefix. It matches each row the predicate selects, and also a list that holds
 * such a value, so the predicate stays to be checked. A predicate of several conditions gets its
 * filters under `$and`. Undefined when no condition has one.
 */
export function PredicateBounds(
  predicate: DecodedOperand,
  { schemaId, tableName }: { schemaId: string; tableName: string },
): Document | undefined {
  const fields = [PRIMARY_KEY, ...DeclaredIndexFields(schemaId, tableName)];
  const conditions = conditionsOf(predicate);
  const filters = conditions
    .map((condition) => filterOf(condition, fields))
    .filter((filter) => filter !== undefined);
  if (
    filters.length === 0 ||
    BSON.calculateObjectSize({ filters }) > MOST_BYTES_OF_FILTER
  ) {
    return undefined;
  }
  return conditions.length > 1 ? { $and: filters } : filters[0];
}

/**
 * Leaves only native filters in a pipeline that selects one range, and answers the accumulator that
 * counts its rows, so MongoDB counts them on the keys of the index. It fetches a row to check an
 * expression in a `$match`, or to match the `null` of the default instance, but not to compute an
 * accumulator. Undefined for any other pipeline, which stays as it was, and for a predicate of several
 * conditions, as an index may serve one that only the expression holds.
 */
export function CountOnKeys(pipeline: Document[]): Document | undefined {
  const range: unknown = pipeline.at(-1)?.$match;
  if (!isDocument(range) || pipeline.length > MOST_STAGES_OF_RANGE) {
    return undefined;
  }
  const { $expr: inRange, ...bounds }: { $expr?: DecodedOperand } = range;
  if (
    inRange === undefined ||
    "$and" in bounds ||
    Object.keys(bounds).length === 0
  ) {
    return undefined;
  }
  const checks = [inRange];
  const scope: unknown = pipeline[0].$match;
  if (isDocument(scope) && scope[INSTANCE_FIELD] === null) {
    checks.push(IS_DEFAULT_INSTANCE);
    pipeline[0] = { $match: { [INSTANCE_FIELD]: NOT_A_STRING } };
  }
  pipeline[pipeline.length - 1] = { $match: bounds };
  return { $sum: { $cond: [{ $and: checks }, 1, 0] } };
}
