import {
  DuplicateKeyError,
  IsDuplicateKeyError,
} from "@antelopejs/interface-database";
import { BSON, type Collection, type Document } from "mongodb";

import { GetDatabase } from "../../connection";
import type { ExternalCollection, KeyClass } from "./external-descriptor";
import { ExternalWriteFailure, InvalidValues } from "./external-errors";
import {
  type ExternalPayload,
  NewKey,
  SplitPayload,
  type UnconvertedValue,
  type WriteMode,
} from "./external-payload";
import { TimeLimit } from "./external-probe";
import {
  type BsonDocument,
  type BsonValue,
  KeyMatch,
  KeyText,
} from "./external-read";
import { KeylessWriteRefusal } from "./external-refusals";
import { FiltersOnIds, MatchesOnStoredRows } from "./table-writes";
import { isDocument, Temporary } from "./utils";

/** How an insert treats a document whose `_id` already exists. */
type ConflictMode = "update" | "replace";

type NativeCollection = Collection<Document>;

const CANONICAL = { relaxed: false };

/** Where a write reads what it is about to change: a secondary may be behind. */
const PRIMARY = "primary";

const KEY_RENDERINGS: Record<KeyClass, (key: BsonValue) => string> = {
  objectId: (key) => (key instanceof BSON.ObjectId ? key.toHexString() : ""),
  string: (key) => KeyTextOf(key),
  number: (key) => KeyTextOf(key),
  uuid: (key) => (key instanceof BSON.Binary ? key.toUUID().toHexString() : ""),
  object: (key) => BSON.EJSON.stringify(key, CANONICAL),
  date: (key) => (key instanceof Date ? key.toISOString() : ""),
};

const KEY_RENDERING_BY_CLASS = new Map(Object.entries(KEY_RENDERINGS));

function KeyTextOf(key: BsonValue): string {
  return key instanceof BSON.Long ? key.toString() : (KeyText(key) ?? "");
}

/** A key as reads render it. */
function RenderKey(key: KeyClass, value: BsonValue): string {
  return KEY_RENDERING_BY_CLASS.get(key)?.(value) ?? "";
}

/**
 * The `_id`s the selection answers, as stored. The projection that normalizes the rows renders
 * them, and two stored keys may read as one text, so it carries the stored one along.
 */
async function StoredIds(
  native: NativeCollection,
  pipeline: Document[],
): Promise<BsonValue[]> {
  const stored = Temporary("key");
  const stages = pipeline.map((stage) => {
    const projection: unknown = stage.$project;
    return isDocument(projection)
      ? { $project: { ...projection, [stored]: "$_id" } }
      : stage;
  });
  const rows = await native
    .aggregate<BsonDocument>(
      [...stages, { $project: { _id: { $ifNull: [`$${stored}`, "$_id"] } } }],
      { readPreference: PRIMARY, ...TimeLimit() },
    )
    .toArray();
  return rows.map((row) => row._id);
}

function KeyClassOf(collection: ExternalCollection): KeyClass {
  if (!collection.key) {
    throw KeylessWriteRefusal(collection);
  }
  return collection.key;
}

/**
 * The filters a write applies, one command each: the selection's own matches when it is nothing
 * else, otherwise the `_id`s the selection answers, so a page or a comparison on a normalized value
 * selects the documents written as it selects those read. The `_id`s keep the matches made on stored
 * documents, which a document may no longer pass by then.
 */
async function WriteTargets(
  native: NativeCollection,
  pipeline: Document[],
): Promise<Document[]> {
  const { matches, isWholePipeline } = MatchesOnStoredRows(pipeline);
  if (isWholePipeline) {
    return [matches.length > 0 ? { $and: matches } : {}];
  }
  return FiltersOnIds(await StoredIds(native, pipeline), matches);
}

function KeyFilter(key: BsonValue): Document {
  return { _id: { $eq: key } };
}

function KeyAssertion(
  collection: ExternalCollection,
  key: BsonValue,
): Document {
  return key === undefined ? {} : KeyMatch(KeyClassOf(collection), [key]);
}

function UpdatePipeline(fields: Document, removed: string[]): Document[] {
  const stages: Document[] = [];
  if (Object.keys(fields).length > 0) {
    stages.push({ $set: fields });
  }
  if (removed.length > 0) {
    stages.push({ $unset: removed });
  }
  return stages;
}

/** The update of an upsert. One that writes no field still inserts a missing document, with its `_id` alone. */
function UpsertStages({ key, fields, removed }: ExternalPayload) {
  const stages = UpdatePipeline(fields, removed);
  return stages.length > 0 ? stages : { $setOnInsert: { _id: key } };
}

async function Insert(
  collection: ExternalCollection,
  native: NativeCollection,
  values: Document[],
  conflict?: ConflictMode,
): Promise<string[]> {
  const key = KeyClassOf(collection);
  if (values.length === 0) {
    return [];
  }
  const mode: WriteMode = conflict ?? "insert";
  const prepared = values.map((value) => {
    const payload = SplitPayload(collection, mode, value);
    if (payload.unconverted.length > 0) {
      throw InvalidValues(
        collection.collection,
        payload.unconverted.map((unconverted) => unconverted.failure),
      );
    }
    return { ...payload, key: NewKey(collection, payload.key) };
  });
  if (!conflict) {
    const documents = prepared.map((payload): Document => ({
      _id: payload.key,
      ...payload.fields,
    }));
    await native.insertMany(documents, { ordered: true, ...TimeLimit() });
  } else {
    await native.bulkWrite(
      prepared.map((payload) => ({
        updateOne: {
          filter: KeyFilter(payload.key),
          update: UpsertStages(payload),
          upsert: true,
        },
      })),
      { ordered: true, ...TimeLimit() },
    );
  }
  return prepared.map((payload) => RenderKey(key, payload.key));
}

/** Refuses the values that do not convert unless no targeted document reads differently. */
async function RefuseUnconverted(
  collection: ExternalCollection,
  native: NativeCollection,
  filter: Document,
  unconverted: UnconvertedValue[],
) {
  if (unconverted.length === 0) {
    return;
  }
  const differing = await native.countDocuments(
    {
      $and: [
        filter,
        { $expr: { $or: unconverted.map((value) => value.differs) } },
      ],
    },
    { readPreference: PRIMARY, ...TimeLimit() },
  );
  if (differing > 0) {
    throw InvalidValues(
      collection.collection,
      unconverted.map((value) => value.failure),
    );
  }
}

async function Modify(
  collection: ExternalCollection,
  native: NativeCollection,
  targets: Document[],
  write: { mode: WriteMode; value: Document },
): Promise<number> {
  const payload = SplitPayload(collection, write.mode, write.value);
  const stages = UpdatePipeline(payload.fields, payload.removed);
  if (stages.length === 0) {
    return 0;
  }
  const assertion = KeyAssertion(collection, payload.key);
  const filters = targets.map((target) => ({ $and: [target, assertion] }));
  for (const filter of filters) {
    await RefuseUnconverted(collection, native, filter, payload.unconverted);
  }
  let updated = 0;
  for (const filter of filters) {
    const result = await native.updateMany(filter, stages, TimeLimit());
    updated += result.modifiedCount;
  }
  return updated;
}

/** One write on an external collection, as `SelectionQuery` hands it over. */
export interface ExternalWrite {
  kind: string;
  value: Document | Document[];
  pipeline: Document[];
  conflict?: ConflictMode;
}

async function Run(
  collection: ExternalCollection,
  native: NativeCollection,
  write: ExternalWrite,
): Promise<number | string[]> {
  if (write.kind === "insert") {
    const values = [write.value].flat();
    return Insert(collection, native, values, write.conflict);
  }
  const targets = await WriteTargets(native, write.pipeline);
  if (write.kind === "delete") {
    let deleted = 0;
    for (const target of targets) {
      const result = await native.deleteMany(target, TimeLimit());
      deleted += result.deletedCount;
    }
    return deleted;
  }
  const mode: WriteMode = write.kind === "replace" ? "replace" : "update";
  return Modify(collection, native, targets, {
    mode,
    value: [write.value].flat()[0],
  });
}

/**
 * Runs an insert, update, replace or delete on an external collection: declared scalar fields
 * only, through the write-back guard, never a whole-document replace, and with the server's
 * refusals mapped to readable errors.
 */
export async function RunExternalWrite(
  collection: ExternalCollection,
  write: ExternalWrite,
): Promise<number | string[]> {
  KeyClassOf(collection);
  const native = (await GetDatabase()).collection(collection.collection);
  try {
    return await Run(collection, native, write);
  } catch (error) {
    throw error instanceof Error
      ? await WithIndexFields(
          native,
          ExternalWriteFailure(error, collection.collection),
        )
      : error;
  }
}

/**
 * A duplicate key whose fields the server did not report, as an insert's write error does not,
 * completed from the collection's own index.
 */
async function WithIndexFields(
  native: NativeCollection,
  error: Error,
): Promise<Error> {
  if (!IsDuplicateKeyError(error) || error.fields.length > 0) {
    return error;
  }
  const indexes = await native.indexes().catch(() => []);
  const index = indexes.find((entry) => entry.name === error.index);
  return index
    ? new DuplicateKeyError(error.index, Object.keys(index.key))
    : error;
}
