import { setImmediate } from "node:timers/promises";
import type { AggregationCursor, Collection, Document } from "mongodb";

/** How long a read decodes rows before it lets the other work of the process run. */
const DECODING_SLICE_MS = 5;

/**
 * The rows the first reply to `run` holds, where the server stops at 101 by default. A reply that fills
 * up costs one more trip, so this fits a page of 1,000 rows. The later replies hold all that fits in 16 MB,
 * and the server fills them faster, so a long read gains nothing from a larger first one.
 */
export const FIRST_REPLY_ROWS = 1001;

/**
 * Hands to `take` each row `cursor` already holds, without fetching more. One reply of the server holds
 * up to 16 MB of rows, which take hundreds of milliseconds to decode, so other work runs between two
 * slices of them.
 */
export async function TakeHeldRows(
  cursor: AggregationCursor<Document>,
  take: (row: Document) => void,
): Promise<void> {
  let sliceEnd = performance.now() + DECODING_SLICE_MS;
  let [row] = cursor.readBufferedDocuments(1);
  while (row) {
    take(row);
    if (performance.now() >= sliceEnd) {
      await setImmediate();
      sliceEnd = performance.now() + DECODING_SLICE_MS;
    }
    [row] = cursor.readBufferedDocuments(1);
  }
}

/** Kills the server cursor `cursor` still names, if any; one the driver killed or exhausted names none. */
export async function KillServerCursor(
  collection: Collection,
  cursor: AggregationCursor<Document>,
): Promise<void> {
  const id = cursor.id;
  if (id === undefined || id.isZero()) {
    return;
  }
  await collection.db
    .command(
      { killCursors: collection.collectionName, cursors: [id] },
      { readPreference: cursor.readPreference },
    )
    .catch(() => undefined);
}
