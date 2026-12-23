import type { Collection, Document } from "mongodb";

import type { BsonDocument } from "./external-read";
import { PRIMARY_KEY } from "./utils";

/** The `_id`s one write names, few enough to keep its filter under the 16 MB a command holds. */
const IDS_PER_WRITE = 10_000;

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
  pipeline: Document[],
  fields: string[] = [],
): Promise<BsonDocument[]> {
  const kept = Object.fromEntries(
    [PRIMARY_KEY, ...fields].map((field) => [field, 1]),
  );
  return collection
    .aggregate([...pipeline, { $project: kept }], { readPreference: "primary" })
    .toArray();
}

function StillMatching(rows: BsonDocument[], matches: unknown[]): Document {
  const ids = rows.map((row) => row[PRIMARY_KEY]);
  return { $and: [{ [PRIMARY_KEY]: { $in: ids } }, ...matches] };
}

/**
 * The filters that, one write each, select the rows `pipeline` answers. A write takes a filter and no
 * other stage. Behind a slice or a read of another table, the `_id`s are read first, and the filters
 * keep the matches made on stored rows, which a row may no longer pass by then.
 */
export async function WriteFilters(
  collection: Collection,
  pipeline: Document[],
): Promise<Document[]> {
  const { matches, isWholePipeline } = MatchesOnStoredRows(pipeline);
  if (isWholePipeline) {
    return [matches.length > 0 ? { $and: matches } : {}];
  }
  const rows = await RowsFromPrimary(collection, pipeline);
  const filters: Document[] = [];
  for (let start = 0; start < rows.length; start += IDS_PER_WRITE) {
    filters.push(
      StillMatching(rows.slice(start, start + IDS_PER_WRITE), matches),
    );
  }
  return filters;
}

/**
 * Replaces each row `pipeline` answers, which keeps its own `_id`. A `replacement` that has an `_id`
 * replaces that row only, as one MongoDB replacement: the driver retries it, and a change feed reads the
 * document it wrote. Answers how many rows it modified.
 */
export async function ReplaceRows(
  collection: Collection,
  pipeline: Document[],
  replacement: Document,
): Promise<number> {
  const { _id: id, ...fields }: { _id?: unknown } = replacement;
  if (id !== undefined) {
    const [filter] = await WriteFilters(collection, [
      ...pipeline,
      { $match: { _id: { $eq: id } } },
    ]);
    if (!filter) {
      return 0;
    }
    const document = { _id: id, ...fields };
    return (await collection.replaceOne(filter, document)).modifiedCount;
  }
  const change = {
    $replaceWith: {
      $mergeObjects: [{ _id: "$_id" }, { $literal: fields }],
    },
  };
  let replaced = 0;
  for (const filter of await WriteFilters(collection, pipeline)) {
    replaced += (await collection.updateMany(filter, [change])).modifiedCount;
  }
  return replaced;
}

/**
 * Applies `change` to each row `pipeline` answers, with the fields `lookups` its `$lookup`s added to that
 * row. An update cannot look them up, so they are read first and sent along. The update reads the other
 * fields itself. Answers how many rows it modified.
 */
export async function UpdateWithLookups(
  collection: Collection,
  pipeline: Document[],
  change: Document,
  lookups: string[],
): Promise<number> {
  const { matches } = MatchesOnStoredRows(pipeline);
  const rows = await RowsFromPrimary(collection, pipeline, lookups);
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
  );
  return modifiedCount;
}
