import type { Document } from "mongodb";
import type { QueryStage } from "@antelopejs/interface-database/common";

import {
  type DecodedOperand,
  INSTANCE_FIELD,
  isDocument,
  isString,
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
 * Leaves only native filters in a pipeline that selects one range, and answers the accumulator that
 * counts its rows, so MongoDB counts them on the keys of the index. It fetches a row to check an
 * expression in a `$match`, or to match the `null` of the default instance, but not to compute an
 * accumulator. Undefined for any other pipeline, which stays as it was.
 */
export function CountOnKeys(pipeline: Document[]): Document | undefined {
  const range: unknown = pipeline.at(-1)?.$match;
  if (!isDocument(range) || pipeline.length > MOST_STAGES_OF_RANGE) {
    return undefined;
  }
  const { $expr: inRange, ...bounds }: { $expr?: DecodedOperand } = range;
  if (inRange === undefined || Object.keys(bounds).length === 0) {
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
