import assert from "node:assert";
import type { Document } from "mongodb";
import { generate as randomstring } from "randomstring";
import type { QueryStage } from "@antelopejs/interface-database/common";
import type { InstanceId } from "@antelopejs/interface-database/schema";

export const PRIMARY_KEY = "_id";
export const INSTANCE_FIELD = "_instance";
export const BOOKKEEPING_COLLECTION = "__antelope_instances";
const COLLECTION_NAME_SEPARATOR = "__";
export const INSTANCE_INDEX_SUFFIX = "__i";
const TIE_BREAK_INDEX_SUFFIX = "__id";

export function collectionName(schemaId: string, tableName: string): string {
  if (
    schemaId.includes(COLLECTION_NAME_SEPARATOR) ||
    tableName.includes(COLLECTION_NAME_SEPARATOR)
  ) {
    throw new Error(
      `schemaId and tableName may not contain "${COLLECTION_NAME_SEPARATOR}" (got schemaId="${schemaId}", tableName="${tableName}")`,
    );
  }
  return `${schemaId}${COLLECTION_NAME_SEPARATOR}${tableName}`;
}

export function instanceIndexName(indexId: string): string {
  return `${indexId}${INSTANCE_INDEX_SUFFIX}`;
}

/** The name of the index `name` once `_id` ends its keys. */
export function tieBreakIndexName(name: string): string {
  return `${name}${TIE_BREAK_INDEX_SUFFIX}`;
}

/** Tells whether a value is a string, keeping what is known of its type. */
export function isString<Value>(value: Value): value is Value & string {
  return typeof value === "string";
}

/** Tells whether a value is an object or `null`, as `typeof` reports both. */
export function isObjectOrNull<Value>(
  value: Value,
): value is Value & (object | null) {
  return typeof value === "object";
}

/** Tells whether a value is a non-null object, read as a MongoDB document. */
export function isDocument<Value>(value: Value): value is Value & Document {
  return typeof value === "object" && value !== null;
}

/**
 * Tells whether a value is an instance of this realm's `Object`: an object or a function, but
 * not `null`, a primitive, or an object without `Object.prototype` in its chain.
 */
export function isObjectInstance<Value>(value: Value): value is Value & object {
  return value instanceof Object;
}

/** Tells whether a value is an instance of this realm's `Function`, as `instanceof Function` narrows it. */
export function isCallable<Value>(value: Value): value is Value & Function {
  return value instanceof Function;
}

/**
 * Tells whether `table` has the stage handler `key`, a method of its class or a field of its own.
 * The `stage_` prefix keeps the `Object.prototype` members out of the answer.
 */
export function hasKey<Table extends object>(
  table: Table,
  key: `stage_${string}`,
): key is Extract<keyof Table, `stage_${string}`> {
  return key in table;
}

/** The own value of `table` under `key`, never one inherited from `Object.prototype`. */
export function ownEntry<Value>(
  table: Record<string, Value> | undefined,
  key: string,
): Value | undefined {
  return table !== undefined && Object.hasOwn(table, key)
    ? table[key]
    : undefined;
}

/**
 * The `id` option a stage records, read as `stage?.options?.id` reads it, whatever
 * the stage's name: the schema, instance, table and instance lifecycle stages
 * record one.
 */
export function StageId(stage: QueryStage | undefined): InstanceId | undefined {
  const options = stage?.options;
  return isObjectOrNull(options) && options !== null && "id" in options
    ? options.id
    : undefined;
}

export function normalizeInstanceId(
  id: InstanceId | null | undefined,
): string | null {
  if (id === undefined || id === null || id === "") {
    return null;
  }
  if (!isString(id)) {
    throw new Error(
      `Invalid instance id: expected string, got ${JSON.stringify(id)}`,
    );
  }
  return id;
}

export function DefaultExpression(data: string | Document, def: any) {
  return def === undefined ? data : { $ifNull: [data, def] };
}

/**
 * Reads the top-level field `name` of `root`. A name that holds a dot or starts with `$` is one field
 * name, never a path, so it goes through `$getField`.
 */
export function ReadField(root: string, name: string): string | Document {
  return NamesField(name)
    ? `${root}.${name}`
    : { $getField: { field: { $literal: name }, input: root } };
}

/** Tells whether MongoDB takes `document` as a replacement: it reads a first-level name with a leading `$` as an operator. */
export function IsReplacement(document: Document): boolean {
  return !Object.keys(document).some((name) => name.startsWith("$"));
}

/** Tells whether an object literal of an expression takes `name` as the name of a field. */
export function NamesField(name: string): boolean {
  return name !== "" && !name.startsWith("$") && !name.includes(".");
}

/**
 * The record that holds `values` under `names`, as an expression. `$setField` writes the names an
 * object literal does not take. Both leave out a field whose value is missing.
 */
export function RecordExpression(
  names: string[],
  values: DecodedOperand[],
): Document {
  if (names.every(NamesField)) {
    return Object.fromEntries(names.map((name, i) => [name, values[i]]));
  }
  return {
    $mergeObjects: names.map((name, i) =>
      NamesField(name)
        ? { [name]: values[i] }
        : {
            $setField: {
              field: { $literal: name },
              input: {},
              value: values[i],
            },
          },
    ),
  };
}

/** Drops the documents without a value at `field`, which `$lookup` takes for a match of a null, missing or empty local key. */
export function HasValue(field: string): Document {
  return { $match: { $expr: { $gt: [`$${field}`, null] } } };
}

export function Temporary(name?: string) {
  return `temporary_${name ? `${name}_` : ""}${randomstring({ capitalization: "lowercase", length: 16 })}`;
}

export type { QueryStage };

/** An operand as `DecodeValue` answers it: a literal, or an aggregation expression. */
export type DecodedOperand =
  | string
  | number
  | boolean
  | bigint
  | null
  | undefined
  | Date
  | Document
  | DecodedOperand[];

const INT32_RANGE = 2 ** 32;

/** `value`, or the unsigned number the 32 bits of a negative one hold, as `>>>` reads it. */
export function UnsignedInt32(value: DecodedOperand): Document {
  const number = Temporary();
  const low = { $add: [{ $mod: [`$$${number}`, INT32_RANGE] }, INT32_RANGE] };
  return {
    $let: {
      vars: { [number]: value },
      in: {
        $cond: [
          { $lt: [`$$${number}`, 0] },
          { $mod: [low, INT32_RANGE] },
          `$$${number}`,
        ],
      },
    },
  };
}

/** Decodes a subquery read in `scope`, the context that holds the arguments bound where it is read. */
export type ArgumentProvider = (
  subQuery: QueryStage[],
  scope: DecodingContext,
) => Document | string | Promise<Document | string>;

function isArgumentProvider(
  arg: ArgumentProvider | string,
): arg is ArgumentProvider {
  return typeof arg === "function";
}

export class DecodingContext {
  public args: Record<number, ArgumentProvider | string> = {};
  public subquery?: ArgumentProvider;
  /**
   * The array expression each `$map` variable (`$$var`) iterates, typed as the `source` an
   * `ArrayLookup` takes. A `$lookup` pipeline cannot read `$map` variables, so a join keyed on one
   * is planned from this source instead.
   */
  public mapVarSources = new Map<string, DecodedOperand>();
  /** What the whole query reads, shared by its subqueries. */
  public reads = { hasObjectKeys: false };

  /**
   * A child scope that adds `bindings` to this context's args, for a function body. Two bodies
   * of one function decoded side by side each read their own bindings, never the other's.
   */
  public bind(bindings: Record<number, ArgumentProvider | string>) {
    const scope = new DecodingContext();
    scope.args = { ...this.args, ...bindings };
    scope.subquery = this.subquery;
    scope.mapVarSources = this.mapVarSources;
    scope.reads = this.reads;
    return scope;
  }

  public decodeSubquery(stages: QueryStage[]) {
    if (stages[0]?.stage === "arg") {
      const num = stages[0].args[0];
      const subquery = this.args[num];
      assert(subquery, "Unknown arg used");
      assert(!isString(subquery), "No query arg for query?");
      return subquery(stages, this);
    }
    if (this.subquery) {
      return this.subquery(stages, this);
    }
    throw new Error("Subquery with no handler?");
  }

  /**
   * Rebases the outer references, which are document paths that include the
   * wrapped field (`$_wrapped.key`), onto `parentRoot`. The variable named by
   * `parentRoot` must therefore hold the whole document, not the wrapped value.
   */
  public withRoot(parentRoot: string) {
    const remapString = (value: string): string => {
      if (value === "$$ROOT") {
        return parentRoot;
      } else if (value.match(/^\$[^$]/)) {
        return `${parentRoot}.${value.substring(1)}`;
      }
      return value;
    };

    const remapValue = (value: Document | string): Document | string => {
      if (isString(value)) {
        return remapString(value);
      }
      if (isDocument(value) && "$first" in value) {
        const inner: unknown = value.$first;
        return {
          $first:
            isString(inner) || isDocument(inner) ? remapValue(inner) : inner,
        };
      }
      return value;
    };

    const newContext = new DecodingContext();
    for (const [id, arg] of Object.entries(this.args)) {
      if (isArgumentProvider(arg)) {
        newContext.args[Number(id)] = async (subQuery: QueryStage[]) => {
          const result = await arg(subQuery, this);
          return remapValue(result);
        };
      } else {
        newContext.args[Number(id)] = remapString(arg);
      }
    }
    newContext.mapVarSources = new Map(this.mapVarSources);
    newContext.reads = this.reads;
    return newContext;
  }
}
