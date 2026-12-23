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

/**
 * The filters that, one write each, select the rows `pipeline` answers. A write takes a filter and no
 * other stage. Behind a slice or a read of another table, the `_id`s are read first, from the primary,
 * and the filters keep the matches made on stored rows, which a row may no longer pass by then.
 */
export async function WriteFilters(
  collection: Collection,
  pipeline: Document[],
): Promise<Document[]> {
  const { matches, isWholePipeline } = MatchesOnStoredRows(pipeline);
  if (isWholePipeline) {
    return [matches.length > 0 ? { $and: matches } : {}];
  }
  const rows = await collection
    .aggregate([...pipeline, { $project: { [PRIMARY_KEY]: 1 } }], {
      readPreference: "primary",
    })
    .toArray();
  const filters: Document[] = [];
  for (let start = 0; start < rows.length; start += IDS_PER_WRITE) {
    const ids = rows
      .slice(start, start + IDS_PER_WRITE)
      .map((row: BsonDocument) => row[PRIMARY_KEY]);
    filters.push({ $and: [{ [PRIMARY_KEY]: { $in: ids } }, ...matches] });
  }
  return filters;
}
