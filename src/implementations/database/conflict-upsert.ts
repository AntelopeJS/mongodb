import {
  type AnyBulkWriteOperation,
  type Collection,
  type Document,
  MongoBulkWriteError,
} from "mongodb";

import { PrimaryKeyDuplicateAt } from "./indexes";
import { INSTANCE_FIELD, IsReplacement } from "./utils";

/** The fewest rows sent as plain inserts first. A refused try costs a round trip, which fewer rows do not repay. */
const LEAST_INSERTS = 100;

function identityFilter(doc: Document): Document {
  const id: unknown = doc._id;
  const instance: unknown = doc[INSTANCE_FIELD];
  return { _id: id, [INSTANCE_FIELD]: instance };
}

const UPSERTS = {
  update: (doc: Document): AnyBulkWriteOperation => ({
    updateOne: {
      filter: identityFilter(doc),
      update: [
        {
          $replaceWith: {
            $mergeObjects: ["$$ROOT", { $literal: doc }],
          },
        },
      ],
      upsert: true,
    },
  }),
  replace: (doc: Document): AnyBulkWriteOperation => {
    const target = { filter: identityFilter(doc), upsert: true };
    return IsReplacement(doc)
      ? { replaceOne: { ...target, replacement: doc } }
      : {
          updateOne: {
            ...target,
            update: [{ $replaceWith: { $literal: doc } }],
          },
        };
  },
};

/**
 * Inserts the first of `documents`, in order, up to one whose `_id` exists, and answers how many it
 * inserted. MongoDB writes plain inserts in groups, and upserts one by one. A short list inserts nothing.
 */
async function InsertUntilHeld(
  collection: Collection,
  documents: Document[],
): Promise<number> {
  if (documents.length < LEAST_INSERTS) {
    return 0;
  }
  try {
    await collection.insertMany(documents);
    return documents.length;
  } catch (error) {
    const at =
      error instanceof MongoBulkWriteError
        ? PrimaryKeyDuplicateAt(error)
        : undefined;
    if (at === undefined) {
      throw error;
    }
    return at;
  }
}

/**
 * Writes `documents` in order, to the end: as plain inserts up to the first
 * `_id` that exists, then as upserts that update or replace the row holding
 * that `_id` in the document's instance. An upsert that loses
 * an `_id` race to a concurrent insert resumes from that operation, which then
 * matches the winner's row. An operation refused twice in a row throws: its
 * `_id` is held by another instance, or was deleted and inserted again between
 * the attempts.
 */
export async function UpsertAll(
  collection: Collection,
  documents: Document[],
  conflictMode: keyof typeof UPSERTS,
): Promise<void> {
  const inserted = await InsertUntilHeld(collection, documents);
  const operations = documents.slice(inserted).map(UPSERTS[conflictMode]);
  let start = 0;
  let refused: number | undefined;
  while (start < operations.length) {
    try {
      await collection.bulkWrite(operations.slice(start));
      return;
    } catch (error) {
      const at =
        error instanceof MongoBulkWriteError
          ? PrimaryKeyDuplicateAt(error)
          : undefined;
      if (at === undefined || start + at === refused) {
        throw error;
      }
      refused = start + at;
      start = refused;
    }
  }
}
