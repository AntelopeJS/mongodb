import type {
  ColumnDescription,
  DeclaredReading,
  Measure,
} from "@antelopejs/interface-database-catalog";
import { Binary, type Document } from "mongodb";

import {
  type DeclaredKind,
  type KeyFinding,
  READS,
  UNADDRESSABLE_NAME,
} from "../database/external-descriptor";
import {
  UUID_SUBTYPE,
  type ValidatorProperty,
  type ValidatorSchema,
} from "../database/external-probe";
import { Described, Failure, type Source, ValueOf } from "./measures";

/** How many sampled values of one native type one field holds. */
interface FieldType {
  type: string;
  count: number;
}

/** What the sample says about one top-level field. */
interface FieldStats {
  name: string;
  position: number;
  types: FieldType[];
}

interface FieldGroup {
  _id: { field: string; type: string };
  count: number;
  position: number;
  example: Binary | Document | string | number | null;
}

interface CountRow {
  rows: number;
}

const ID_FIELD = "_id";
const DOMINANT_SHARE = 0.8;
const PERCENT = 100;
const UNADDRESSABLE =
  "MongoDB reads a name with a dot or a leading $ as a path or an operator";
const NULL_TYPES = new Set(["null", "undefined"]);
const GENERATED_KEYS = new Set(["objectId", "uuid"]);
const READ_ONLY =
  "an embedded value comes back altered by a read, so it is never written";

/** The declaration each native type reads as, and the exact text a number may also be read as. */
const READINGS = new Map<string, DeclaredKind>([
  ["objectId", "string"],
  ["uuid", "string"],
  ["string", "string"],
  ["int", "number"],
  ["long", "number"],
  ["double", "number"],
  ["decimal", "number"],
  ["date", "date"],
  ["bool", "boolean"],
  ["object", "object"],
  ["array", "array"],
]);

const VALIDATOR_TYPES = new Map<string, string>([
  ["number", "double"],
  ["binData", "uuid"],
]);

const FIELD_TYPES: Document[] = [
  { $project: { pairs: { $objectToArray: "$$ROOT" } } },
  { $unwind: { path: "$pairs", includeArrayIndex: "position" } },
  {
    $group: {
      _id: { field: "$pairs.k", type: { $type: "$pairs.v" } },
      count: { $sum: 1 },
      position: { $min: "$position" },
      example: { $first: "$pairs.v" },
    },
  },
];

function NativeType(group: FieldGroup): string {
  const isUuid =
    group._id.type === "binData" &&
    group.example instanceof Binary &&
    group.example.sub_type === UUID_SUBTYPE;
  return isUuid ? "uuid" : group._id.type;
}

interface SampledStats {
  rows: number;
  fields: FieldStats[];
}

const FALLBACK_ROWS = 1000;

/**
 * The sampled native types of every top-level field, with the number of documents sampled. A
 * sample whose read runs out of time is read again from its first 1,000 documents, and one that
 * still does not finish rejects: it says nothing of the fields.
 */
async function SampledFields(
  source: Source,
  relation: string,
): Promise<SampledStats> {
  const smaller = {
    ...source,
    stages: [...source.stages, { $limit: FALLBACK_ROWS }],
  };
  const whole = await FieldsOf(source);
  const sampled = whole.status === "ok" ? whole : await FieldsOf(smaller);
  if (sampled.status !== "ok") {
    throw new Error(
      `The sample of '${relation}' did not finish: ${Failure(sampled)}`,
    );
  }
  return sampled.value;
}

async function FieldsOf(source: Source): Promise<Measure<SampledStats>> {
  const counted = await Described<CountRow>(source, [{ $count: "rows" }]);
  if (counted.status !== "ok") {
    return counted;
  }
  const measured = await Described<FieldGroup>(source, FIELD_TYPES);
  if (measured.status !== "ok") {
    return measured;
  }
  const groups = measured.value;
  const fields = new Map<string, FieldStats>();
  for (const group of groups) {
    const stats = fields.get(group._id.field) ?? {
      name: group._id.field,
      position: group.position,
      types: [],
    };
    stats.position = Math.min(stats.position, group.position);
    stats.types.push({ type: NativeType(group), count: group.count });
    fields.set(group._id.field, stats);
  }
  return {
    status: "ok",
    value: {
      rows: counted.value[0]?.rows ?? 0,
      fields: [...fields.values()].sort((left, right) =>
        left.name === ID_FIELD
          ? -1
          : right.name === ID_FIELD
            ? 1
            : left.position - right.position,
      ),
    },
  };
}

async function ElementTypes(
  source: Source,
  field: string,
): Promise<Measure<FieldType[]>> {
  return Described<FieldType>(source, [
    { $project: { element: `$${field}` } },
    { $unwind: "$element" },
    { $group: { _id: { $type: "$element" }, count: { $sum: 1 } } },
    { $project: { _id: 0, type: "$_id", count: 1 } },
  ]);
}

function Values(types: FieldType[]): FieldType[] {
  return types
    .filter((entry) => !NULL_TYPES.has(entry.type))
    .sort((left, right) => right.count - left.count);
}

function Total(types: FieldType[]): number {
  return types.reduce((sum, entry) => sum + entry.count, 0);
}

function Dominant(types: FieldType[]): string | undefined {
  const values = Values(types);
  const [first] = values;
  return first && first.count >= DOMINANT_SHARE * Total(values)
    ? first.type
    : undefined;
}

/**
 * The declaration that reads most of a field's values, when it reads 80% of them: int, long,
 * double and decimal all read as `number`, ObjectId, UUID and string as `string`.
 */
function DominantKind(types: FieldType[]): DeclaredKind | undefined {
  const values = Values(types);
  const counts = new Map<DeclaredKind, number>();
  for (const entry of values) {
    const kind = READINGS.get(entry.type);
    if (kind) {
      counts.set(kind, (counts.get(kind) ?? 0) + entry.count);
    }
  }
  const total = Total(values);
  return [...counts.entries()].find(
    ([, count]) => count >= DOMINANT_SHARE * total,
  )?.[0];
}

function Shares(types: FieldType[]): string {
  const values = Values(types);
  const total = Total(values);
  return values
    .map(
      (entry) =>
        `${entry.type} ${Math.round((entry.count / total) * PERCENT)}%`,
    )
    .join(" | ");
}

function Lossy(kind: DeclaredKind, types: FieldType[]): string | undefined {
  const values = Values(types);
  const unread = values.filter((entry) => !READS[kind].includes(entry.type));
  const notes = unread.map(
    (entry) =>
      `${entry.count} of ${Total(values)} values are ${entry.type} and read as null`,
  );
  if (
    kind === "number" &&
    values.some((entry) => entry.type === "long" || entry.type === "decimal")
  ) {
    notes.push(
      "long and decimal values read as doubles, exact only within 2^53 and 15 digits",
    );
  }
  return notes.length > 0 ? notes.join("; ") : undefined;
}

function Reading(
  declared: string,
  kind: DeclaredKind,
  types: FieldType[],
): DeclaredReading {
  const lossy = Lossy(kind, types);
  return lossy ? { declared, lossy } : { declared };
}

function ScalarAccepts(
  kind: DeclaredKind,
  types: FieldType[],
): DeclaredReading[] {
  const accepts = [Reading(kind, kind, types)];
  const hasExactText = Values(types).some(
    (entry) => entry.type === "long" || entry.type === "decimal",
  );
  if (kind === "number" && hasExactText) {
    accepts.push(Reading("string", "string", types));
  }
  return accepts;
}

/** The one declaration that reads every element of an array, `array` and mixed elements having none. */
function ElementKind(elements: FieldType[]): DeclaredKind | undefined {
  const kinds = new Set(
    Values(elements).map((entry) => READINGS.get(entry.type)),
  );
  const [kind] = kinds;
  return kinds.size === 1 && kind !== "array" ? kind : undefined;
}

/** Why an array has no declaration, when no declaration reads all its elements. */
function UnsupportedElements(
  elements: Measure<FieldType[]>,
): string | undefined {
  if (elements.status !== "ok") {
    return `the read of its elements did not finish: ${Failure(elements)}`;
  }
  const values = Values(elements.value);
  if (values.length === 0) {
    return "the sample holds no element of it";
  }
  if (ElementKind(values)) {
    return undefined;
  }
  return values.length === 1
    ? `elements of type ${values[0].type} are not supported`
    : `its elements read as no one declaration: ${Shares(values)}`;
}

function Unsupported(
  types: FieldType[],
  kind: DeclaredKind | undefined,
): string | undefined {
  const [first] = Values(types);
  if (!first) {
    return "the sample holds only null for it";
  }
  if (kind) {
    return undefined;
  }
  return READINGS.get(first.type) || Dominant(types) !== first.type
    ? `no native type covers 80% of the sampled values: ${Shares(types)}`
    : `values of type ${first.type} are not supported`;
}

interface DescribedField {
  stats: FieldStats;
  rows: number;
  property?: ValidatorProperty;
  /** The types of its elements, for a field that mostly holds arrays. */
  elements?: Measure<FieldType[]>;
}

function ValidatorTypes(property: ValidatorProperty | undefined): FieldType[] {
  const bsonType = property?.bsonType;
  const declared = bsonType === undefined ? [] : [bsonType].flat();
  return declared.map((type) => ({
    type: VALIDATOR_TYPES.get(type) ?? type,
    count: 1,
  }));
}

function Accepts(
  field: DescribedField,
  types: FieldType[],
  key: KeyFinding,
): DeclaredReading[] {
  const kind = DominantKind(types);
  if (field.stats.name === ID_FIELD) {
    return key.key ? [{ declared: "string" }] : [];
  }
  if (UNADDRESSABLE_NAME.test(field.stats.name)) {
    return [];
  }
  if (kind === "array") {
    const element = ElementKind(ValueOf(field.elements) ?? []);
    return element ? [Reading(`${element}[]`, "array", types)] : [];
  }
  return kind ? ScalarAccepts(kind, types) : [];
}

function Native(
  types: FieldType[],
  property: ValidatorProperty | undefined,
): string {
  const validatorType = property?.bsonType
    ? ` (validator: ${[property.bsonType].flat().join(" | ")})`
    : "";
  return `${Shares(types) || "null"}${validatorType}`;
}

/** Why a field has no declaration, when it has none. */
function Refusal(
  field: DescribedField,
  types: FieldType[],
  key: KeyFinding,
): string | undefined {
  if (field.stats.name === ID_FIELD) {
    return key.reason;
  }
  if (UNADDRESSABLE_NAME.test(field.stats.name)) {
    return UNADDRESSABLE;
  }
  const kind = DominantKind(types);
  return kind === "array" && field.elements
    ? UnsupportedElements(field.elements)
    : Unsupported(types, kind);
}

/** What a column says beside its declarations: why it is read-only, its enum. */
function Remarks(
  field: DescribedField,
  types: FieldType[],
): Partial<ColumnDescription> {
  const kind = DominantKind(types);
  const isKey = field.stats.name === ID_FIELD;
  const remarks: Partial<ColumnDescription> = {};
  if (!isKey && (kind === "object" || kind === "array")) {
    remarks.readOnly = READ_ONLY;
  }
  const labels = field.property?.enum?.filter((value) => value !== null);
  if (labels) {
    remarks.enumLabels = labels.map(String);
  }
  return remarks;
}

function Column(field: DescribedField, key: KeyFinding): ColumnDescription {
  const { stats, property } = field;
  const sampled = Values(stats.types);
  const types = sampled.length > 0 ? stats.types : ValidatorTypes(property);
  const accepts = Accepts(field, types, key);
  const column: ColumnDescription = {
    name: stats.name,
    native: Native(types, property),
    nullable: Total(sampled) < field.rows,
    hasDefault: stats.name === ID_FIELD && GENERATED_KEYS.has(key.key ?? ""),
    generated: false,
    identity: null,
    accepts,
    comment: property?.description ?? null,
    ...Remarks(field, types),
  };
  const unsupported = Refusal(field, types, key);
  if (accepts.length === 0 && unsupported) {
    column.unsupported = unsupported;
  }
  return column;
}

function WithValidatorFields(
  fields: FieldStats[],
  validator: ValidatorSchema | undefined,
): FieldStats[] {
  const seen = new Set(fields.map((field) => field.name));
  const named = Object.keys(validator?.properties ?? {}).filter(
    (name) => !seen.has(name),
  );
  return [
    ...fields,
    ...named.map((name, index) => ({
      name,
      position: fields.length + index,
      types: [],
    })),
  ];
}

/**
 * The fields of a collection, one per top-level key the sample holds or the validator names, with
 * `_id` first: their native types and shares, the declarations that read them, and what is lost.
 */
export async function DescribeColumns(
  relation: string,
  source: Source,
  validator: ValidatorSchema | undefined,
  key: KeyFinding,
): Promise<ColumnDescription[]> {
  const sampled = await SampledFields(source, relation);
  const columns: ColumnDescription[] = [];
  for (const stats of WithValidatorFields(sampled.fields, validator)) {
    const elements =
      DominantKind(stats.types) === "array"
        ? await ElementTypes(source, stats.name)
        : undefined;
    columns.push(
      Column(
        {
          stats,
          rows: sampled.rows,
          property:
            validator?.properties &&
            Object.hasOwn(validator.properties, stats.name)
              ? validator.properties[stats.name]
              : undefined,
          elements,
        },
        key,
      ),
    );
  }
  return columns;
}
