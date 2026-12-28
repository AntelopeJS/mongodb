import type { Document } from "mongodb";

import type { DecodedOperand } from "./utils";

const MAX_DATE_MILLISECONDS = 8.64e15;
export const MILLISECONDS_PER_SECOND = 1000;

export function IsDate(value: DecodedOperand): Document {
  return { $eq: [{ $type: value }, "date"] };
}

export function IsFiniteNumber(value: DecodedOperand): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

/**
 * A number operand of `add` or `sub` in the unit `$add` and `$subtract` read on `receiver`: the
 * contract gives seconds on a date, which the server reads as milliseconds, and the number as sent
 * on any other receiver. A constant is scaled here, so the server never multiplies a constant it
 * could evaluate ahead of the `$cond`.
 */
export function SecondsOnDate(
  receiver: DecodedOperand,
  operand: DecodedOperand,
) {
  if (IsFiniteNumber(operand)) {
    return {
      $cond: [IsDate(receiver), operand * MILLISECONDS_PER_SECOND, operand],
    };
  }
  return {
    $multiply: [
      operand,
      { $cond: [IsDate(receiver), MILLISECONDS_PER_SECOND, 1] },
    ],
  };
}

/**
 * A bound of `during`. On a date, a number is milliseconds since the UNIX epoch, as `new Date(n)`
 * reads it. Every other receiver or bound compares as sent.
 *
 * `$add` holds only a number `new Date` can read: the server evaluates it ahead of the `$cond` when
 * the bound is a constant, and refuses the whole pipeline on anything else.
 */
export function DuringBound(receiverIsDate: Document, bound: DecodedOperand) {
  if (bound instanceof Date) {
    return bound;
  }
  const readable = {
    $and: [
      { $isNumber: [bound] },
      { $gte: [bound, -MAX_DATE_MILLISECONDS] },
      { $lte: [bound, MAX_DATE_MILLISECONDS] },
    ],
  };
  return {
    $cond: [
      { $and: [receiverIsDate, readable] },
      { $add: [new Date(0), { $cond: [readable, bound, 0] }] },
      bound,
    ],
  };
}
