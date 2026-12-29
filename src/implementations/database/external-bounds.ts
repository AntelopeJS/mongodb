import { type Document, ObjectId, Timestamp } from "mongodb";

import type { ExternalCollection, KeyClass } from "./external-descriptor";
import {
  type BsonValue,
  ComparisonOf,
  Constant,
  ConstantKind,
  type FieldComparison,
  IsPlainDocument,
  KeyExpression,
  KeyText,
  KeyValues,
} from "./external-read";
import { isString, ownEntry, PRIMARY_KEY } from "./utils";

/** The stored values a field compares by, in the order MongoDB gives the types. */
interface ValueClass {
  /** The least value past the class. */
  next: BsonValue;
  /**
   * Where the values out of the class that may pass a comparison are stored, given whether it has a
   * low end. Undefined when the class also holds values that pass without being in the range.
   */
  beside: (path: string, hasLow: boolean) => Document[] | undefined;
}

/** A comparison with a constant, as ends no stored value that passes it is out of. */
interface StoredEnds {
  field: string;
  low?: BsonValue;
  high?: BsonValue;
  values: ValueClass;
}

const FIRST_STRING = "";
const FIRST_OBJECT = { $literal: {} };
const FIRST_BOOLEAN = false;
const FIRST_TIMESTAMP = new Timestamp(0n);
const HEX_KEY = /^[0-9a-f]{24}$/;

/** The native types a string field reads as a text, which sorts apart from the stored value. */
const RENDERED_TYPES = ["objectId", "uuid", "decimal", "long"];
const RENDERED_NUMBERS = ["decimal", "long"];

/** The operators that answer for any operand, where a `$divide` fails on some. */
const TOTAL_OPERATORS = new Set([
  "$eq",
  "$ne",
  "$gt",
  "$gte",
  "$lt",
  "$lte",
  "$and",
  "$or",
  "$not",
  "$ifNull",
]);

function Between(path: string, low: BsonValue, next: BsonValue): Document {
  return { $and: [{ $gte: [path, low] }, { $lt: [path, next] }] };
}

function Numbers(path: string): Document {
  return Between(path, Number.NaN, FIRST_STRING);
}

/** A class whose field reads null for every other value: null passes a comparison that has no low end. */
function OrNull(next: BsonValue): ValueClass {
  return {
    next,
    beside: (path, hasLow) => (hasLow ? [] : [{ $gte: [path, next] }]),
  };
}

const NUMBERS = OrNull(FIRST_STRING);
const DATES = OrNull(FIRST_TIMESTAMP);
/** A BSON symbol sorts among the strings and reads null, so a range of strings needs a low end. */
const STRINGS: ValueClass = {
  next: FIRST_OBJECT,
  beside: (path, hasLow) =>
    hasLow
      ? [Between(path, FIRST_OBJECT, FIRST_BOOLEAN), Numbers(path)]
      : undefined,
};
const STRING_KEYS: ValueClass = { next: FIRST_OBJECT, beside: () => [] };
const OBJECT_ID_KEYS: ValueClass = { next: FIRST_BOOLEAN, beside: () => [] };

/** How far the double that a Long or a Decimal128 reads as may be from the stored value. */
function Rounding(value: number): number {
  return Math.abs(value) * Number.EPSILON + Number.MIN_VALUE;
}

type ConstantEnds = Pick<StoredEnds, "low" | "high" | "values">;

function KeyEnds(
  { key }: ExternalCollection,
  constant: BsonValue,
): ConstantEnds | undefined {
  const text =
    ConstantKind(constant) === "string" ? KeyText(constant) : undefined;
  if (text === undefined) {
    return undefined;
  }
  if (key === "string") {
    return { low: text, high: text, values: STRING_KEYS };
  }
  if (key !== "objectId" || !HEX_KEY.test(text)) {
    return undefined;
  }
  const id = new ObjectId(text);
  return { low: id, high: id, values: OBJECT_ID_KEYS };
}

/** The ends a constant sets on a field, undefined when the order of the stored values is not that of the reads. */
function ConstantEndsOf(
  collection: ExternalCollection,
  field: string,
  constant: BsonValue,
): ConstantEnds | undefined {
  if (field === PRIMARY_KEY) {
    return KeyEnds(collection, constant);
  }
  const descriptor = ownEntry(collection.fields, field);
  if (!descriptor || ConstantKind(constant) !== descriptor.kind) {
    return undefined;
  }
  const { kind, nativeTypes } = descriptor;
  if (kind === "number" && Number.isFinite(constant)) {
    const value = Number(constant);
    const low = value - Rounding(value);
    return { low, high: value + Rounding(value), values: NUMBERS };
  }
  if (kind === "date") {
    return { low: constant, high: constant, values: DATES };
  }
  const isText =
    kind === "string" &&
    !RENDERED_TYPES.some((type) => nativeTypes.includes(type));
  return isText
    ? { low: constant, high: constant, values: STRINGS }
    : undefined;
}

function StoredEndsOf(
  collection: ExternalCollection,
  { operator, field, operand }: FieldComparison,
): StoredEnds | undefined {
  const ends = ConstantEndsOf(collection, field, Constant(operand));
  switch (operator) {
    case "$gt":
    case "$gte":
      return ends && { field, low: ends.low, values: ends.values };
    case "$lt":
    case "$lte":
      return ends && { field, high: ends.high, values: ends.values };
    case "$eq":
      return ends && { field, ...ends };
    default:
      return undefined;
  }
}

/** The stored values one field takes in the rows that pass every comparison of `ends`, undefined when no range holds them. */
function RangeOf(field: string, ends: StoredEnds[]): Document | undefined {
  const path = `$${field}`;
  const [{ values }] = ends;
  const lows = ends.filter(({ low }) => low !== undefined);
  const highs = ends.filter(({ high }) => high !== undefined);
  const beside = values.beside(path, lows.length > 0);
  if (!beside) {
    return undefined;
  }
  const within = {
    $and: [
      ...lows.map(({ low }) => ({ $gte: [path, { $literal: low }] })),
      ...highs.map(({ high }) => ({ $lte: [path, { $literal: high }] })),
      ...(highs.length > 0 ? [] : [{ $lt: [path, values.next] }]),
    ],
  };
  return beside.length > 0 ? { $or: [within, ...beside] } : within;
}

/** The stored values a string field reads as one text: itself, its ObjectId, its UUID, or a number not seen in the sample. */
function SameText(
  collection: ExternalCollection,
  { operator, field, operand }: FieldComparison,
): Document | undefined {
  const constant = Constant(operand);
  const descriptor = ownEntry(collection.fields, field);
  if (
    operator !== "$eq" ||
    descriptor?.kind !== "string" ||
    ConstantKind(constant) !== "string" ||
    RENDERED_NUMBERS.some((type) => descriptor.nativeTypes.includes(type))
  ) {
    return undefined;
  }
  const path = `$${field}`;
  const text = KeyText(constant) ?? "";
  const ids = [
    ...(HEX_KEY.test(text) ? [new ObjectId(text)] : []),
    ...KeyValues("uuid", [text]),
  ].map((id) => ({ $eq: [path, id] }));
  return {
    $or: [{ $eq: [path, { $literal: text }] }, ...ids, Numbers(path)],
  };
}

function CannotFail(expression: BsonValue): boolean {
  if (!IsPlainDocument(expression)) {
    return !Array.isArray(expression);
  }
  return Object.entries(expression).every(
    ([operator, operands]) =>
      operator === "$literal" ||
      (TOTAL_OPERATORS.has(operator) && [operands].flat().every(CannotFail)),
  );
}

/**
 * The parts a row must all pass, up to the first that may fail on a row: a row the later parts drop
 * still reaches that one, and a query that fails on it keeps failing.
 */
function LeadingParts(expression: BsonValue): BsonValue[] {
  const all = AllParts(expression);
  const failing = all.findIndex((part) => !CannotFail(part));
  return failing < 0 ? all : all.slice(0, failing + 1);
}

function AllParts(expression: BsonValue): BsonValue[] {
  const parts = IsPlainDocument(expression) ? expression.$and : undefined;
  return Array.isArray(parts) ? parts.flatMap(AllParts) : [expression];
}

function EitherBounds(
  collection: ExternalCollection,
  expression: BsonValue,
): Document | undefined {
  const parts = IsPlainDocument(expression) ? expression.$or : undefined;
  if (!Array.isArray(parts)) {
    return undefined;
  }
  const bounds = parts.map((part) => StoredBounds(collection, part));
  return bounds.every((bound) => bound !== undefined)
    ? { $or: bounds }
    : undefined;
}

/**
 * An expression on the stored documents that every row passing a compiled filter passes, so an index
 * of the collection serves it ahead of the filter itself, which stays to be checked on the row.
 * MongoDB compares expressions by type as well as by value, and never reads them through an index
 * that holds an array. Undefined when no comparison with a constant narrows the documents, or when
 * a collation decides which texts are equal.
 */
export function StoredBounds(
  collection: ExternalCollection,
  expression: BsonValue,
): Document | undefined {
  if (collection.collated) {
    return undefined;
  }
  const bounds: Document[] = [];
  const ranges = new Map<string, StoredEnds[]>();
  for (const part of LeadingParts(expression)) {
    const comparison = ComparisonOf(part);
    const isConstant =
      comparison !== undefined &&
      !(isString(comparison.operand) && comparison.operand.startsWith("$"));
    const whole = isConstant
      ? SameText(collection, comparison)
      : EitherBounds(collection, part);
    const ends =
      isConstant && !whole ? StoredEndsOf(collection, comparison) : undefined;
    if (whole) {
      bounds.push(whole);
    }
    if (ends) {
      ranges.set(ends.field, [...(ranges.get(ends.field) ?? []), ends]);
    }
  }
  for (const [field, ends] of ranges) {
    const range = RangeOf(field, ends);
    if (range) {
      bounds.push(range);
    }
  }
  return bounds.length > 0 ? { $and: bounds } : undefined;
}

/** Whether the stages keep, order and normalize the documents of a collection, and leave each its own `_id`. */
function KeepIds(stages: Document[]): boolean {
  const others = stages.filter(
    (stage) => !("$match" in stage || "$sort" in stage),
  );
  return others.length === 1 && "$project" in others[0];
}

/** The stored `_id` that reads as a value of the row: an ObjectId, a UUID and a date read as another value. */
function StoredKey(key: KeyClass, value: BsonValue): BsonValue {
  return key === "objectId" || key === "uuid" || key === "date"
    ? KeyExpression(key, value)
    : value;
}

/**
 * The stages that read the documents of `other` by the `_id` a join compares with a value of the row
 * bound to `left`, ahead of the `stages` that answer its rows. None when the join compares no `_id`,
 * or compares numbers, whose text may stand for another number than the stored one.
 */
export function JoinedById(
  { key }: ExternalCollection,
  stages: Document[],
  predicate: BsonValue,
  left: string,
): Document[] {
  if (!key || key === "number" || !KeepIds(stages)) {
    return [];
  }
  const isOnLeft = (operand: BsonValue) =>
    ConstantKind(operand) === "string" &&
    KeyText(operand)?.startsWith(`${left}.`) === true;
  const joined = LeadingParts(predicate)
    .map(ComparisonOf)
    .find(
      (comparison) =>
        comparison?.operator === "$eq" &&
        comparison.field === PRIMARY_KEY &&
        isOnLeft(comparison.operand),
    );
  return joined
    ? [
        {
          $match: {
            $expr: {
              $eq: [`$${PRIMARY_KEY}`, StoredKey(key, joined.operand)],
            },
          },
        },
      ]
    : [];
}
