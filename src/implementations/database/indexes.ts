import assert from "node:assert";
import { type Document, MongoBulkWriteError, MongoServerError } from "mongodb";
import { Logging } from "@antelopejs/interface-core/logging";
import { DuplicateKeyError } from "@antelopejs/interface-database";
import type { IndexDefinition } from "@antelopejs/interface-database/schema";

import {
  DUPLICATE_INDEX_PATTERN,
  DUPLICATE_KEY_CODE,
  PRIMARY_KEY_INDEX,
} from "./external-errors";
import { FindIndex } from "./schema";
import {
  type DecodedOperand,
  INSTANCE_INDEX_SUFFIX,
  isDocument,
  PRIMARY_KEY,
} from "./utils";

const SINGLE_FIELD = 1;

const warnedIndexes = new WeakSet<IndexDefinition>();

export interface ResolvedIndex {
  schemaId: string;
  tableName: string;
  indexId: string | undefined;
  fields: string[];
  definition?: IndexDefinition;
}

export function ResolveIndex(
  schemaId: string,
  tableName: string,
  indexId: string | undefined,
): ResolvedIndex {
  const id = indexId ?? PRIMARY_KEY;
  const definition =
    id === PRIMARY_KEY ? undefined : FindIndex(schemaId, tableName, id);
  return {
    schemaId,
    tableName,
    indexId,
    fields: definition?.fields ?? [id],
    definition,
  };
}

export function SingleIndexField(index: ResolvedIndex): string {
  assert(
    index.fields.length === SINGLE_FIELD,
    `Index "${index.indexId}" spans ${index.fields.length} fields, but this operation needs a single-field index`,
  );
  return index.fields[0];
}

/** The keys of a compound index as a list of tuples, each with one value per field. */
export function ToKeyTuples(
  index: ResolvedIndex,
  decodedKeys: DecodedOperand,
): unknown[][] {
  const keys = Array.isArray(decodedKeys) ? decodedKeys : [decodedKeys];
  const isSingleTuple =
    keys.length > 0 && keys.every((key) => !Array.isArray(key));
  const tuples = isSingleTuple ? [keys] : keys;
  const { fields } = index;
  return tuples.map((key): unknown[] => {
    assert(
      Array.isArray(key) && key.length === fields.length,
      `Index "${index.indexId}" takes keys of ${fields.length} values ([${fields.join(", ")}])`,
    );
    return key;
  });
}

/**
 * The `$match` of the rows whose `field` equals one of `keys`. `$in` refuses a record that starts
 * with a name such as `$price`, so each key of a list with an object gets its own `$eq`.
 */
export function MatchKeys(field: string, keys: readonly unknown[]): Document {
  return keys.some((key) => isDocument(key) && !(key instanceof Date))
    ? { $or: keys.map((key) => ({ [field]: { $eq: key } })) }
    : { [field]: { $in: keys } };
}

export function WarnIfNotCrossInstance(index: ResolvedIndex) {
  const { definition } = index;
  if (!definition || definition.crossInstance) {
    return;
  }
  if (warnedIndexes.has(definition)) {
    return;
  }
  warnedIndexes.add(definition);
  Logging.Warn(
    `Cross-instance query on "${index.schemaId}.${index.tableName}" uses index "${index.indexId}", which is not declared crossInstance: it may be slow. Set crossInstance: true on this index to keep cross-instance queries fast.`,
  );
}

/** The declared index a physical index of the collection serves. */
function declaredIndexId(physicalName: string): string {
  if (physicalName === PRIMARY_KEY_INDEX) {
    return PRIMARY_KEY;
  }
  return physicalName.endsWith(INSTANCE_INDEX_SUFFIX)
    ? physicalName.slice(0, -INSTANCE_INDEX_SUFFIX.length)
    : physicalName;
}

/** The physical index named by a write MongoDB refused for a duplicate key (E11000). */
function duplicatedIndex(error: MongoServerError): string | undefined {
  if (error.code !== DUPLICATE_KEY_CODE) {
    return undefined;
  }
  return DUPLICATE_INDEX_PATTERN.exec(error.message)?.[1];
}

/**
 * The position, in its batch, of the first operation of a bulk write that
 * MongoDB refused because its `_id` already exists; undefined for any other refusal.
 */
export function PrimaryKeyDuplicateAt(
  error: MongoBulkWriteError,
): number | undefined {
  if (duplicatedIndex(error) !== PRIMARY_KEY_INDEX) {
    return undefined;
  }
  return [error.writeErrors].flat()[0]?.index;
}

/**
 * The typed error of a write MongoDB refused for a duplicate key (E11000),
 * naming the declared index rather than its physical, instance-prefixed one;
 * any other error as it was. A batch reports its first refused row.
 */
export function TypedWriteError<WriteFailure>(
  schemaId: string,
  tableName: string,
  error: WriteFailure,
): WriteFailure | DuplicateKeyError {
  const physicalName =
    error instanceof MongoServerError ? duplicatedIndex(error) : undefined;
  if (!physicalName) {
    return error;
  }
  const index = ResolveIndex(
    schemaId,
    tableName,
    declaredIndexId(physicalName),
  );
  return new DuplicateKeyError(index.indexId ?? PRIMARY_KEY, index.fields);
}
