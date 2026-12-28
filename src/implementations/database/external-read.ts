import {
  Binary,
  BSON,
  type Code,
  type DBRef,
  Decimal128,
  type Document,
  Double,
  Int32,
  Long,
  type MaxKey,
  type MinKey,
  ObjectId,
  type Timestamp,
  UUID,
} from "mongodb";

import {
  type DeclaredKind,
  type ExternalCollection,
  type FieldDescriptor,
  type KeyClass,
  READS,
} from "./external-descriptor";
import { StoredUuid, UuidText } from "./external-uuid";
import { isObjectInstance, ownEntry } from "./utils";

/** A document of BSON values, as a compiled query expression or a document the driver answered. */
export interface BsonDocument {
  [field: string]: BsonValue;
}

/** A value a compiled query expression, or a document the driver answered, can hold. */
export type BsonValue =
  | BsonDocument
  | BsonValue[]
  | Binary
  | Double
  | Int32
  | ObjectId
  | Long
  | Decimal128
  | Timestamp
  | MinKey
  | MaxKey
  | Code
  | DBRef
  | RegExp
  | Date
  | string
  | number
  | boolean
  | bigint
  | null
  | undefined;

type KeyValue = ObjectId | UUID | Long | Date | Document | string | number;

const ID_FIELD = "_id";
const OBJECT_ID_TEXT = /^[0-9a-f]{24}$/i;
const UUID_TEXT =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const NUMBER_TEXT = /^-?(0|[1-9]\d*)(\.\d+)?(e[+-]?\d+)?$/i;
const SPECIAL_NUMBER_TEXT = /^(NaN|-?Infinity)$/;
const INTEGER_TEXT = /^-?(0|[1-9]\d*)$/;
const ROOT_FIELD = /^\$\$ROOT\.([^.$][^.]*)$/;
const UUID_SUBTYPE = 4;
const ELEMENT = "element";
const CANONICAL = { relaxed: false };
const STRING_NATIVE = new Set(["string", "objectId", "uuid"]);

/** The Long an integer's text spells, or undefined past 64 bits, where `Long.fromString` wraps around. */
export function ExactLong(text: string): Long | undefined {
  const integer = BigInt(text);
  return BigInt.asIntN(64, integer) === integer
    ? Long.fromBigInt(integer)
    : undefined;
}

/** The number a key's text spells. An integer past 64 bits is one only as the text of a double. */
function ParseNumberKey(text: string): KeyValue | undefined {
  if (!NUMBER_TEXT.test(text)) {
    return undefined;
  }
  const number = Number(text);
  if (!INTEGER_TEXT.test(text) || Number.isSafeInteger(number)) {
    return number;
  }
  return ExactLong(text) ?? (String(number) === text ? number : undefined);
}

function ParseDateKey(text: string): KeyValue | undefined {
  const date = new Date(text);
  return !Number.isNaN(date.getTime()) && date.toISOString() === text
    ? date
    : undefined;
}

/** Whether a parsed key holds a `$`-prefixed field at any depth, which MongoDB reads as an operator. */
function HoldsOperator(value: Document): boolean {
  return Object.entries(value).some(
    ([field, inner]) =>
      field.startsWith("$") || (isPlainRecord(inner) && HoldsOperator(inner)),
  );
}

function ParseObjectKey(text: string): KeyValue | undefined {
  try {
    const parsed: unknown = BSON.EJSON.parse(text, CANONICAL);
    return isPlainRecord(parsed) && !HoldsOperator(parsed) ? parsed : undefined;
  } catch {
    return undefined;
  }
}

const KEY_PARSERS: Record<KeyClass, (text: string) => KeyValue | undefined> = {
  objectId: (text) =>
    OBJECT_ID_TEXT.test(text) ? new ObjectId(text) : undefined,
  string: (text) => text,
  number: ParseNumberKey,
  uuid: (text) => (UUID_TEXT.test(text) ? new UUID(text) : undefined),
  object: ParseObjectKey,
  date: ParseDateKey,
};

const KEY_PARSER_BY_CLASS = new Map(Object.entries(KEY_PARSERS));

/** Tells whether a key bound is a scalar, the only kind of value `KeyText` renders. */
export function IsKeyScalar(
  value: unknown,
): value is string | number | boolean | bigint {
  return (
    typeof value === "string" ||
    typeof value === "number" ||
    typeof value === "boolean" ||
    typeof value === "bigint"
  );
}

export function KeyText(value: BsonValue): string | undefined {
  if (isObjectInstance(value) || value === null || value === undefined) {
    return undefined;
  }
  return String(value);
}

/**
 * The native values a rendered key addresses: at most one, of the collection's key type class.
 * Text that does not parse as that class addresses nothing, rather than raising.
 */
export function KeyValues(key: KeyClass, keys: BsonValue[]): KeyValue[] {
  return keys
    .map((value) => KeyText(value))
    .filter((text): text is string => text !== undefined)
    .map((text) => KEY_PARSER_BY_CLASS.get(key)?.(text))
    .filter((value): value is KeyValue => value !== undefined);
}

/**
 * The Decimal128 a number key's text spells, unless an integer spells it exactly: MongoDB compares a
 * double with a Decimal128 by their exact values, so 11.1 alone misses a stored 11.10.
 */
function DecimalKey(text: string): Decimal128[] {
  const isInteger = INTEGER_TEXT.test(text) && ExactLong(text) !== undefined;
  const isNumber = NUMBER_TEXT.test(text) || SPECIAL_NUMBER_TEXT.test(text);
  if (isInteger || !isNumber) {
    return [];
  }
  try {
    return [Decimal128.fromString(text)];
  } catch {
    return [];
  }
}

/** Every stored `_id` that reads as one of the rendered keys. */
function StoredKeys(key: KeyClass, keys: BsonValue[]): BsonValue[] {
  const decimals =
    key === "number"
      ? keys.flatMap((value) => DecimalKey(KeyText(value) ?? ""))
      : [];
  return [...KeyValues(key, keys), ...decimals];
}

/** A `$match` on `_id` for constant rendered keys. */
export function KeyMatch(key: KeyClass, keys: BsonValue[]): Document {
  const values = StoredKeys(key, keys);
  return values.length === 1
    ? { _id: { $eq: values[0] } }
    : { _id: { $in: values } };
}

const KEY_CONVERSIONS = new Map(
  Object.entries({
    objectId: "objectId",
    string: "string",
    number: "decimal",
    date: "date",
  }),
);

/**
 * The key of a join, `null` when the row lacks it. MongoDB bounds no index with a missing value, and
 * reads the whole joined collection for that row.
 */
export function JoinKey(key: BsonValue): Document {
  return { $ifNull: [key, null] };
}

/** An expression converting a runtime value, rendered or native, to the key type class. */
export function KeyExpression(key: KeyClass, value: BsonValue): BsonValue {
  if (key === "uuid") {
    return StoredUuid(value);
  }
  const to = KEY_CONVERSIONS.get(key);
  return to
    ? { $convert: { input: value, to, onError: null, onNull: null } }
    : value;
}

function Typed(path: string, type: string): Document {
  return { $cond: [{ $eq: [{ $type: path }, type] }, path, null] };
}

type ReadBinary = (value: BsonValue) => BsonValue;

const READ_EXPRESSIONS: Record<
  DeclaredKind,
  (path: string, binary: ReadBinary) => BsonValue
> = {
  string: (path, binary) => ({
    $cond: [
      { $eq: [{ $type: path }, "string"] },
      path,
      {
        $cond: [
          { $in: [{ $type: path }, ["objectId", "decimal", "long"]] },
          { $toString: path },
          {
            $cond: [{ $eq: [{ $type: path }, "binData"] }, binary(path), null],
          },
        ],
      },
    ],
  }),
  number: (path) => ({
    $cond: [{ $isNumber: path }, { $toDouble: path }, null],
  }),
  boolean: (path) => Typed(path, "bool"),
  date: (path) => Typed(path, "date"),
  object: (path) => Typed(path, "object"),
  array: (path) => Typed(path, "array"),
  any: (path) => path,
};

/**
 * The expression a declared field reads as, from the stored value at `$<field>`. A string field
 * answers a binary value as `binary` reads it, and as stored without one.
 */
export function ReadExpression(
  descriptor: FieldDescriptor,
  binary: ReadBinary = (value) => value,
): BsonValue {
  const path = `$${descriptor.field}`;
  if (descriptor.kind !== "array" || !descriptor.element) {
    return READ_EXPRESSIONS[descriptor.kind](path, binary);
  }
  return {
    $cond: [
      { $isArray: path },
      {
        $map: {
          input: path,
          as: ELEMENT,
          in: READ_EXPRESSIONS[descriptor.element](`$$${ELEMENT}`, binary),
        },
      },
      null,
    ],
  };
}

const KEY_READS: Record<KeyClass, () => BsonValue> = {
  objectId: () => ({ $toString: "$_id" }),
  string: () => "$_id",
  number: () => ({ $toString: "$_id" }),
  uuid: () => UuidText("$_id"),
  object: () => "$_id",
  date: () => ({ $toString: "$_id" }),
};

/**
 * The stages that turn a client document into the row a declaration reads: `_id` rendered from
 * the key type class, each declared field converted to its declared kind or null, and every
 * undeclared field dropped.
 */
export function NormalizingStages(collection: ExternalCollection): Document[] {
  const fields = Object.values(collection.fields);
  if (fields.length === 0 && !collection.key) {
    return [{ $replaceWith: { $literal: {} } }];
  }
  const projection: Document = {
    _id: collection.key ? KEY_READS[collection.key]() : 0,
  };
  for (const descriptor of fields) {
    projection[descriptor.field] = ReadExpression(descriptor, UuidText);
  }
  return [{ $project: projection }];
}

/** The value a compiled constant stands for. */
export function Constant(value: BsonValue): BsonValue {
  return isObjectInstance(value) && "$literal" in value
    ? value.$literal
    : value;
}

const CONSTANT_KINDS = new Map<unknown, DeclaredKind>([
  [String, "string"],
  [Number, "number"],
  [Boolean, "boolean"],
  [Date, "date"],
]);

export function ConstantKind(value: BsonValue): DeclaredKind | undefined {
  return value === null || value === undefined
    ? undefined
    : CONSTANT_KINDS.get(value.constructor);
}

function FieldOf(value: BsonValue): string | undefined {
  const text = ConstantKind(value) === "string" ? KeyText(value) : undefined;
  return text === undefined ? undefined : ROOT_FIELD.exec(text)?.[1];
}

export function IsCompiledExpression(value: BsonValue): boolean {
  const text = ConstantKind(value) === "string" ? KeyText(value) : undefined;
  if (text !== undefined) {
    return text.startsWith("$");
  }
  return (
    IsPlainDocument(value) &&
    Object.keys(value).some((key) => key.startsWith("$") && key !== "$literal")
  );
}

function FieldCandidates(
  descriptor: FieldDescriptor,
  constant: BsonValue,
): BsonValue[] | undefined {
  const kind = ConstantKind(constant);
  if (kind !== descriptor.kind) {
    return undefined;
  }
  if (kind === "string") {
    const readsUnparsed = descriptor.nativeTypes.every((type) =>
      STRING_NATIVE.has(type),
    );
    return readsUnparsed
      ? [
          constant,
          ...KeyValues("objectId", [constant]),
          ...KeyValues("uuid", [constant]),
        ]
      : undefined;
  }
  if (
    descriptor.nativeTypes.includes("array") ||
    (kind === "number" && descriptor.nativeTypes.includes("long"))
  ) {
    return undefined;
  }
  if (kind !== "number") {
    return [constant];
  }
  return Number.isFinite(constant)
    ? [constant, ...DecimalCandidates(descriptor, Number(constant))]
    : undefined;
}

/**
 * The Decimal128 a number equals when the field holds decimals: MongoDB compares a double with a
 * decimal by their exact values, so `11.1` alone misses a stored `11.10`.
 */
function DecimalCandidates(
  descriptor: FieldDescriptor,
  constant: number,
): BsonValue[] {
  return descriptor.nativeTypes.includes("decimal")
    ? [Decimal128.fromString(String(constant))]
    : [];
}

function Candidates(
  collection: ExternalCollection,
  field: string,
  constant: BsonValue,
): BsonValue[] | undefined {
  if (field === ID_FIELD) {
    return collection.key && ConstantKind(constant) === "string"
      ? StoredKeys(collection.key, [constant])
      : undefined;
  }
  const descriptor = ownEntry(collection.fields, field);
  return descriptor ? FieldCandidates(descriptor, constant) : undefined;
}

const COMPARISONS = new Map<string, (candidates: BsonValue[]) => Document>([
  [
    "$eq",
    (candidates) =>
      candidates.length === 1 ? { $eq: candidates[0] } : { $in: candidates },
  ],
  ["$ne", (candidates) => ({ $nin: candidates })],
]);

/** A compiled comparison read with the field on its left. */
export interface FieldComparison {
  operator: string;
  field: string;
  operand: BsonValue;
}

const SWAPPED = new Map([
  ["$eq", "$eq"],
  ["$ne", "$ne"],
  ["$gt", "$lt"],
  ["$gte", "$lte"],
  ["$lt", "$gt"],
  ["$lte", "$gte"],
]);

/** The comparison a compiled expression makes between a field of the row and another operand, if it is one. */
export function ComparisonOf(
  expression: BsonValue,
): FieldComparison | undefined {
  const [entry, ...others] = IsPlainDocument(expression)
    ? Object.entries(expression)
    : [];
  const [operator, operands] = entry ?? [""];
  const swapped = SWAPPED.get(operator);
  if (!swapped || others.length > 0 || !Array.isArray(operands)) {
    return undefined;
  }
  const [left, right] = operands;
  const field = FieldOf(left);
  if (field) {
    return { operator, field, operand: right };
  }
  const swappedField = FieldOf(right);
  return swappedField
    ? { operator: swapped, field: swappedField, operand: left }
    : undefined;
}

function NativeComparison(
  collection: ExternalCollection,
  expression: BsonDocument,
): Document | undefined {
  const comparison = ComparisonOf(expression);
  const compare = comparison && COMPARISONS.get(comparison.operator);
  if (!compare || IsCompiledExpression(comparison.operand)) {
    return undefined;
  }
  const { field, operand } = comparison;
  const candidates = Candidates(collection, field, Constant(operand));
  return candidates ? { [field]: compare(candidates) } : undefined;
}

/**
 * The native `$match` a compiled filter amounts to, when it is `eq` or `ne` between a declared
 * field or `_id` and a constant, or an `and` of those: the constant converted the way the field
 * reads it, so the index serves the comparison. Anything else answers undefined, and is compared
 * on the normalized row.
 */
export function NativeFilter(
  collection: ExternalCollection,
  expression: BsonValue,
): Document | undefined {
  if (!IsPlainDocument(expression)) {
    return undefined;
  }
  const parts = expression.$and;
  if (!Array.isArray(parts)) {
    return NativeComparison(collection, expression);
  }
  const native = parts.map((part) => NativeFilter(collection, part));
  return native.every((part) => part !== undefined)
    ? { $and: native }
    : undefined;
}

const UNCHANGED_READS: Partial<
  Record<DeclaredKind, readonly (readonly string[])[]>
> = {
  string: [["string"], ["objectId"]],
  number: [READS.number],
  boolean: [READS.boolean],
  date: [READS.date],
};

function SortsAsRead(collection: ExternalCollection, field: string): boolean {
  if (field === ID_FIELD) {
    return collection.key !== undefined;
  }
  const descriptor = ownEntry(collection.fields, field);
  const unchanged = descriptor ? (UNCHANGED_READS[descriptor.kind] ?? []) : [];
  return unchanged.some((types) =>
    descriptor?.nativeTypes.every((type) => types.includes(type)),
  );
}

/**
 * Whether sorting on these fields natively orders rows as their normalized values would: each is
 * `_id`, or a field whose sampled values all read unchanged, or are ObjectIds read as their hex.
 */
export function SortsNatively(
  collection: ExternalCollection,
  fields: string[],
): boolean {
  return fields.every((field) => SortsAsRead(collection, field));
}

const COMPARED_READS: Partial<Record<DeclaredKind, readonly string[]>> = {
  string: ["string"],
  number: READS.number,
  boolean: READS.boolean,
  date: READS.date,
};

/**
 * Whether a range on this field compares the stored values as their reads would: an `_id` of
 * string keys, or a field whose sampled values are all of the declared kind's own types. An
 * ObjectId sorts as its hex does, but never falls between two strings.
 */
export function ComparesNatively(
  collection: ExternalCollection,
  field: string,
): boolean {
  if (field === ID_FIELD) {
    return collection.key === "string";
  }
  const descriptor = ownEntry(collection.fields, field);
  const compared = descriptor ? (COMPARED_READS[descriptor.kind] ?? []) : [];
  return (
    descriptor !== undefined &&
    descriptor.nativeTypes.every((type) => compared.includes(type))
  );
}

/** Whether a parsed value is a plain object; its values are whatever the parser produced. */
function isPlainRecord(value: unknown): value is Document {
  return (
    value instanceof Object && Object.getPrototypeOf(value) === Object.prototype
  );
}

export function IsPlainDocument<Value>(
  value: Value,
): value is Value & BsonDocument {
  return (
    value instanceof Object && Object.getPrototypeOf(value) === Object.prototype
  );
}

function RenderBinary(value: Binary): string | null {
  return value.sub_type === UUID_SUBTYPE ? value.toUUID().toHexString() : null;
}

/**
 * Renders what the pipeline could not: UUIDs as canonical text, other binary data as null, and an
 * object `_id` as canonical Extended JSON when a collection the query reads has object keys.
 */
export function RenderOutput(
  value: BsonValue,
  hasObjectKeys: boolean,
): BsonValue {
  if (value instanceof Binary) {
    return RenderBinary(value);
  }
  if (Array.isArray(value)) {
    return value.map((entry) => RenderOutput(entry, hasObjectKeys));
  }
  if (!IsPlainDocument(value)) {
    return value;
  }
  const rendered: BsonDocument = {};
  for (const [key, entry] of Object.entries(value)) {
    rendered[key] =
      hasObjectKeys && key === ID_FIELD && IsPlainDocument(entry)
        ? BSON.EJSON.stringify(entry, CANONICAL)
        : RenderOutput(entry, hasObjectKeys);
  }
  return rendered;
}
