import type { ClientSession, Collection, Document } from "mongodb";

import type { BsonDocument } from "./external-read";
import { ID_HINT } from "./index-hints";
import { PRIMARY_KEY } from "./utils";

/** The `_id`s one write names, few enough to keep its filter under the 16 MB a command holds. */
const IDS_PER_WRITE = 10_000;

/** The rows a write changes, as the query that selects them. */
interface SelectedRows {
  pipeline: Document[];
  hint?: Document;
  session?: ClientSession;
}

interface WriteTarget {
  filter: Document;
  hint: Document | undefined;
}

function MatchesOnStoredRows(pipeline: Document[]) {
  const matches: unknown[] = [];
  for (const stage of pipeline) {
    if ("$match" in stage) {
      matches.push(stage.$match);
    } else if (!("$sort" in stage)) {
      return { matches, isWholePipeline: false };
    }
  }
  return { matches, isWholePipeline: true };
}

function RowsFromPrimary(
  collection: Collection,
  { pipeline, hint, session }: SelectedRows,
  fields: string[] = [],
): Promise<BsonDocument[]> {
  const kept = Object.fromEntries(
    [PRIMARY_KEY, ...fields].map((field) => [field, 1]),
  );
  return collection
    .aggregate([...pipeline, { $project: kept }], {
      readPreference: "primary",
      hint,
      session,
    })
    .toArray();
}

function StillMatching(rows: BsonDocument[], matches: unknown[]): Document {
  const ids = rows.map((row) => row[PRIMARY_KEY]);
  return { $and: [{ [PRIMARY_KEY]: { $in: ids } }, ...matches] };
}

/**
 * The filters that, one write each, select the rows a query answers. A write takes a filter and no
 * other stage. Behind a slice or a read of another table, the `_id`s are read first, and the filters
 * keep the matches made on stored rows, which a row may no longer pass by then.
 */
async function WriteTargets(
  collection: Collection,
  selected: SelectedRows,
): Promise<WriteTarget[]> {
  const { matches, isWholePipeline } = MatchesOnStoredRows(selected.pipeline);
  if (isWholePipeline) {
    const filter = matches.length > 0 ? { $and: matches } : {};
    return [{ filter, hint: selected.hint }];
  }
  const rows = await RowsFromPrimary(collection, selected);
  const targets: WriteTarget[] = [];
  for (let start = 0; start < rows.length; start += IDS_PER_WRITE) {
    const batch = rows.slice(start, start + IDS_PER_WRITE);
    targets.push({ filter: StillMatching(batch, matches), hint: ID_HINT });
  }
  return targets;
}

/** Applies `change` to each selected row. Answers how many rows it modified. */
export async function UpdateRows(
  collection: Collection,
  selected: SelectedRows,
  change: Document,
): Promise<number> {
  const { session } = selected;
  let updated = 0;
  for (const { filter, hint } of await WriteTargets(collection, selected)) {
    const result = await collection.updateMany(filter, [change], {
      hint,
      session,
    });
    updated += result.modifiedCount;
  }
  return updated;
}

/** Deletes each selected row. Answers how many rows it deleted. */
export async function DeleteRows(
  collection: Collection,
  selected: SelectedRows,
): Promise<number> {
  const { session } = selected;
  let deleted = 0;
  for (const { filter, hint } of await WriteTargets(collection, selected)) {
    const result = await collection.deleteMany(filter, { hint, session });
    deleted += result.deletedCount;
  }
  return deleted;
}

/**
 * Replaces each selected row, which keeps its own `_id`. A `replacement` that has an `_id`
 * replaces that row only, as one MongoDB replacement: the driver retries it, and a change feed reads the
 * document it wrote. Answers how many rows it modified.
 */
export async function ReplaceRows(
  collection: Collection,
  selected: SelectedRows,
  replacement: Document,
): Promise<number> {
  const { _id: id, ...fields }: { _id?: unknown } = replacement;
  if (id !== undefined) {
    const [target] = await WriteTargets(collection, {
      ...selected,
      pipeline: [...selected.pipeline, { $match: { _id: { $eq: id } } }],
    });
    if (!target) {
      return 0;
    }
    const { filter, hint } = target;
    const document = { _id: id, ...fields };
    const replaced = await collection.replaceOne(filter, document, {
      hint,
      session: selected.session,
    });
    return replaced.modifiedCount;
  }
  return UpdateRows(collection, selected, {
    $replaceWith: {
      $mergeObjects: [{ _id: "$_id" }, { $literal: fields }],
    },
  });
}

/**
 * Applies `change` to each selected row, with the fields `lookups` its `$lookup`s added to that
 * row. An update cannot look them up, so they are read first and sent along. The update reads the other
 * fields itself. Answers how many rows it modified.
 */
export async function UpdateWithLookups(
  collection: Collection,
  selected: SelectedRows,
  change: Document,
  lookups: string[],
): Promise<number> {
  const { matches } = MatchesOnStoredRows(selected.pipeline);
  const rows = await RowsFromPrimary(collection, selected, lookups);
  if (rows.length === 0) {
    return 0;
  }
  const { modifiedCount } = await collection.bulkWrite(
    rows.map((row) => ({
      updateOne: {
        filter: StillMatching([row], matches),
        update: [
          {
            $set: Object.fromEntries(
              lookups.map((field) => [field, { $literal: row[field] }]),
            ),
          },
          change,
          { $unset: lookups },
        ],
      },
    })),
    { session: selected.session },
  );
  return modifiedCount;
}
