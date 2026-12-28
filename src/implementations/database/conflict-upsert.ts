import {
  type AnyBulkWriteOperation,
  type Collection,
  type Document,
  MongoBulkWriteError,
} from "mongodb";

import { PrimaryKeyDuplicateAt } from "./indexes";

/** The fewest rows sent as plain inserts first. A refused try costs a round trip, which fewer rows do not repay. */
const LEAST_INSERTS = 100;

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
 * `_id` that exists, then as the upserts `upsertOf` makes. An upsert that loses
 * an `_id` race to a concurrent insert resumes from that operation, which then
 * matches the winner's row. An operation refused twice in a row throws: its
 * `_id` is held by another instance, or was deleted and inserted again between
 * the attempts.
 */
export async function UpsertAll(
  collection: Collection,
  documents: Document[],
  upsertOf: (document: Document) => AnyBulkWriteOperation,
): Promise<void> {
  const inserted = await InsertUntilHeld(collection, documents);
  const operations = documents.slice(inserted).map(upsertOf);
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
