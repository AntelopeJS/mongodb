import {
  Decimal128,
  type Document,
  Double,
  Int32,
  Long,
  ObjectId,
  UUID,
} from "mongodb";

import {
  type ExternalCollection,
  type FieldDescriptor,
  type KeyClass,
  WRITES,
  type WriteType,
} from "./external-descriptor";
import { INSTANCE_FIELD, isString, ownEntry, PRIMARY_KEY } from "./utils";
import { InvalidValues, type InvalidValue } from "./external-errors";
import {
  type BsonDocument,
  type BsonValue,
  ConstantKind,
  ExactLong,
  KeyValues,
  ReadExpression,
} from "./external-read";

/** Which statement a payload is split for: the three treat keys and absences differently. */
export type WriteMode = "insert" | "update" | "replace";

/** A payload split for an external collection. */
export interface ExternalPayload {
  /** The key the payload names: written on insert, required of the document otherwise. */
  key?: BsonValue;
  /** Insert: each declared field's native value. Update and replace: its guarded expression. */
  fields: Document;
  /** Replace: the declared scalar fields the payload left out, which are removed. */
  removed: string[];
  /**
   * Update and replace: values that do not convert to their field's write type. Each is refused
   * unless a read of every targeted document answers it already, which the guard then keeps: a
   * written-back Long beyond 2^53 reads as a double no Long converts from.
   */
  unconverted: UnconvertedValue[];
}

/** A value an update carries that does not convert, with the test of whether a document differs. */
export interface UnconvertedValue {
  failure: InvalidValue;
  differs: Document;
}

const INT32_MAX = 2 ** 31 - 1;
const INT32_MIN = -(2 ** 31);
const ISO_TEXT =
  /^((?:\d{4}|[+-]\d{6})-\d{2}-\d{2})(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?$/;
const DECIMAL_TEXT = /^-?\d+(\.\d+)?(e[+-]?\d+)?$/i;
const GENERATED_KEYS = new Map<string, () => BsonValue>([
  ["objectId", () => new ObjectId()],
  ["uuid", () => new UUID()],
]);

const EXPECTED: Record<WriteType, string> = {
  objectId: "expects an ObjectId: 24 hexadecimal characters",
  uuid: "expects a UUID",
  string: "expects a string",
  int: "expects an integer between -2^31 and 2^31-1",
  long: "expects an integer within the safe range, or the text of a 64-bit one",
  double: "expects a finite number",
  decimal: "expects a finite number, or a decimal text of at most 34 digits",
  date: "expects a date, or the ISO 8601 text of one",
  bool: "expects a boolean",
};

function NumberOf(value: BsonValue): number | undefined {
  return ConstantKind(value) === "number" ? Number(value) : undefined;
}

function ValidDate(date: Date): Date | undefined {
  return Number.isNaN(date.getTime()) ? undefined : date;
}

/** The date an ISO 8601 text spells. `Date` reads one in any prose, and rolls February 31 over to March. */
function IsoDate(text: string): Date | undefined {
  const day = ISO_TEXT.exec(text)?.[1];
  if (day === undefined) {
    return undefined;
  }
  const isRealDay = ValidDate(new Date(day))?.toISOString().startsWith(day);
  return isRealDay ? ValidDate(new Date(text)) : undefined;
}

function DateOf(value: BsonValue): Date | undefined {
  return value instanceof Date
    ? ValidDate(value)
    : IsoDate(isString(value) ? value : "");
}

function LongOf(value: BsonValue): Long | undefined {
  const number = NumberOf(value);
  if (number !== undefined) {
    return Number.isSafeInteger(number) ? Long.fromNumber(number) : undefined;
  }
  return isString(value) && /^-?\d+$/.test(value)
    ? ExactLong(value)
    : undefined;
}

function DecimalOf(value: BsonValue): Decimal128 | undefined {
  const number = NumberOf(value);
  const text =
    number !== undefined && Number.isFinite(number)
      ? String(number)
      : isString(value)
        ? value
        : undefined;
  if (text === undefined || !DECIMAL_TEXT.test(text)) {
    return undefined;
  }
  try {
    return Decimal128.fromString(text);
  } catch {
    return undefined;
  }
}

const WRITERS: Record<WriteType, (value: BsonValue) => BsonValue | undefined> =
  {
    objectId: (value) => KeyValues("objectId", [value])[0],
    uuid: (value) => KeyValues("uuid", [value])[0],
    string: (value) => (isString(value) ? value : undefined),
    int: (value) => {
      const number = NumberOf(value);
      return number !== undefined &&
        Number.isInteger(number) &&
        number >= INT32_MIN &&
        number <= INT32_MAX
        ? new Int32(number)
        : undefined;
    },
    long: LongOf,
    double: (value) => {
      const number = NumberOf(value);
      return number !== undefined && Number.isFinite(number)
        ? new Double(number)
        : undefined;
    },
    decimal: DecimalOf,
    date: DateOf,
    bool: (value) => (ConstantKind(value) === "boolean" ? value : undefined),
  };

const WIDENED = new Set<WriteType>(["int", "long"]);

/**
 * The value stored as the write type. A number the integer types cannot hold becomes a double in a
 * number field alone: a string field reads no double back.
 */
function Written(
  { kind }: FieldDescriptor,
  writeType: WriteType,
  value: BsonValue,
): BsonValue | undefined {
  const converted = WRITERS[writeType](value);
  const isWidened = kind === "number" && WIDENED.has(writeType);
  return converted === undefined && isWidened
    ? WRITERS.double(value)
    : converted;
}

/** The value a read of the field would answer for the incoming value, for the write-back guard. */
function ReadForm(descriptor: FieldDescriptor, value: BsonValue): BsonValue {
  return descriptor.kind === "date" ? (DateOf(value) ?? value) : value;
}

interface Walk {
  collection: ExternalCollection;
  mode: WriteMode;
  failures: InvalidValue[];
  unconverted: UnconvertedValue[];
}

function Converted(
  walk: Walk,
  descriptor: FieldDescriptor,
  writeType: WriteType,
  value: BsonValue,
): BsonValue {
  if (value === null) {
    return null;
  }
  const converted = Written(descriptor, writeType, value);
  if (converted === undefined) {
    walk.failures.push({
      field: descriptor.field,
      reason: EXPECTED[writeType],
    });
  }
  return converted ?? null;
}

/**
 * The value an update stores: converted to the stored value's own type where the field was sampled
 * with that type and its declared kind reads it, so a mixed field stays as each document had it,
 * else to the field's write type.
 */
function StoredTypeExpression(
  walk: Walk,
  descriptor: FieldDescriptor,
  writeType: WriteType,
  value: BsonValue,
): BsonValue {
  if (value === null || value === undefined) {
    return null;
  }
  const converted = Written(descriptor, writeType, value);
  if (converted === undefined) {
    walk.unconverted.push({
      failure: {
        field: descriptor.field,
        reason: EXPECTED[writeType],
      },
      differs: {
        $ne: [
          ReadExpression(descriptor),
          { $literal: ReadForm(descriptor, value) },
        ],
      },
    });
  }
  const fallback =
    converted === undefined ? `$${descriptor.field}` : { $literal: converted };
  const others = (WRITES[descriptor.kind] ?? []).filter(
    (type) => type !== writeType && descriptor.nativeTypes.includes(type),
  );
  return others.reduce<BsonValue>((otherwise, type) => {
    const converted = WRITERS[type](value);
    return converted === undefined
      ? otherwise
      : {
          $cond: [
            {
              $eq: [
                { $type: `$${descriptor.field}` },
                type === "uuid" ? "binData" : type,
              ],
            },
            { $literal: converted },
            otherwise,
          ],
        };
  }, fallback);
}

/**
 * The write-back guard: the stored value stays when a read of it equals the incoming value, so an
 * unchanged field keeps its native type, precision and absence; otherwise the incoming value.
 */
function Guarded(
  walk: Walk,
  descriptor: FieldDescriptor,
  writeType: WriteType,
  value: BsonValue,
): BsonValue {
  const unchanged = {
    $eq: [
      ReadExpression(descriptor),
      { $literal: ReadForm(descriptor, value) },
    ],
  };
  return {
    $cond: [
      (value === null || value === undefined) && writeType !== "uuid"
        ? { $or: [unchanged, UnreadBinary(descriptor)] }
        : unchanged,
      `$${descriptor.field}`,
      StoredTypeExpression(walk, descriptor, writeType, value),
    ],
  };
}

/**
 * Binary data the read answered as null: a null written back over it is the read's own answer,
 * not a change, so the stored bytes stay.
 */
function UnreadBinary(descriptor: FieldDescriptor): Document {
  return { $eq: [{ $type: `$${descriptor.field}` }, "binData"] };
}

function RefuseKey(walk: Walk, name: string) {
  walk.failures.push({
    field: name,
    reason: `is not a declared field: ${walk.collection.collection} is an external collection, and only its declared fields can be written`,
  });
}

function WriteField(
  walk: Walk,
  payload: ExternalPayload,
  name: string,
  value: BsonValue,
) {
  const descriptor = ownEntry(walk.collection.fields, name);
  if (!descriptor) {
    RefuseKey(walk, name);
    return;
  }
  if (walk.mode === "insert" && value === undefined) {
    return;
  }
  if (!descriptor.writeType) {
    if (walk.mode === "insert") {
      walk.failures.push({
        field: name,
        reason: `is read-only: a ${descriptor.kind} value comes back altered by a read, so it is never written`,
      });
    }
    return;
  }
  payload.fields[name] =
    walk.mode === "insert"
      ? Converted(walk, descriptor, descriptor.writeType, value)
      : Guarded(walk, descriptor, descriptor.writeType, value);
}

/**
 * Splits a payload for an external collection: declared scalar fields are written, converted to
 * their native write type or guarded; objects and arrays are read-only; `_instance` is dropped;
 * any other key is refused by name. Every failure is collected, and the write is refused before
 * anything is sent.
 */
export function SplitPayload(
  collection: ExternalCollection,
  mode: WriteMode,
  document: BsonDocument,
): ExternalPayload {
  const walk: Walk = { collection, mode, failures: [], unconverted: [] };
  const payload: ExternalPayload = {
    fields: {},
    removed: [],
    unconverted: walk.unconverted,
  };
  for (const [name, value] of Object.entries(document)) {
    if (name === PRIMARY_KEY) {
      payload.key = value;
    } else if (name !== INSTANCE_FIELD) {
      WriteField(walk, payload, name, value);
    }
  }
  if (mode === "replace") {
    const documentFields = new Set(Object.keys(document));
    payload.removed = Object.values(collection.fields)
      .filter((descriptor) => descriptor.writeType !== undefined)
      .map((descriptor) => descriptor.field)
      .filter((field) => !documentFields.has(field));
  }
  if (walk.failures.length > 0) {
    throw InvalidValues(collection.collection, walk.failures);
  }
  return payload;
}

/** A new document's `_id`: the one given, parsed as the key type class, or a generated one. */
export function NewKey(
  collection: ExternalCollection,
  key: KeyClass,
  given: BsonValue,
): BsonValue {
  if (given !== undefined && given !== null) {
    const [parsed] = KeyValues(key, [given]);
    if (parsed === undefined) {
      throw InvalidValues(collection.collection, [
        {
          field: PRIMARY_KEY,
          reason: `does not parse as a key of type ${key}`,
        },
      ]);
    }
    return parsed;
  }
  const generate = GENERATED_KEYS.get(key);
  if (!generate) {
    throw InvalidValues(collection.collection, [
      {
        field: PRIMARY_KEY,
        reason: `is required: keys of type ${key} are not generated`,
      },
    ]);
  }
  return generate();
}
