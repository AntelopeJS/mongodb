import type { Document } from "mongodb";
import { CROSS_INSTANCE } from "@antelopejs/interface-database/schema";

import { type ExternalCollection, LeadsAnIndex } from "./external-descriptor";
import type { ResolvedIndex } from "./indexes";
import { PRIMARY_KEY, Temporary } from "./utils";

/** Reading a row by its `_id` costs about as much as fetching this many skipped rows. */
const SKIPPED_ROWS_PER_LOOKUP = 10;

/** A query on a table, as far as the stages decoded so far. */
interface TableQuery {
  collection: string;
  pipeline: Document[];
  instanceId: string | typeof CROSS_INSTANCE | undefined;
  /** The collection the query reads on an external instance. */
  external?: { collection: ExternalCollection };
}

/** Whether the stages answer rows of the collection as stored, each at most once. */
function AnswerStoredRows(stages: Document[]): boolean {
  return stages.every((stage) => "$match" in stage);
}

/**
 * Whether an index that does not end with `_id` serves a sort of the query on `index`, so the sort
 * goes without `_id` to keep it. It is a unique index inside one instance, which never holds a value
 * twice, or an index of an external collection, which reads tied rows in the order it stores them.
 */
export function SortsWithoutId(
  query: TableQuery,
  index: ResolvedIndex,
): boolean {
  const isServed = query.external
    ? LeadsAnIndex(query.external.collection, index.fields)
    : index.definition?.unique === true && query.instanceId !== CROSS_INSTANCE;
  return isServed && AnswerStoredRows(query.pipeline);
}

/**
 * The stages that end a page far into a sort of the query, and none after any other pipeline.
 * MongoDB may fetch each row it skips. These make it find the `_id`s of the page first, which an
 * index that ends with `_id` holds, then fetch the rows of the page alone.
 */
export function FetchFarPage(query: TableQuery): Document[] {
  const { collection, external, pipeline } = query;
  const skipped = Number(pipeline.at(-2)?.$skip);
  const count = Number(pipeline.at(-1)?.$limit);
  const isFarPage =
    "$sort" in (pipeline.at(-3) ?? {}) &&
    skipped > count * SKIPPED_ROWS_PER_LOOKUP &&
    AnswerStoredRows(pipeline.slice(0, -3));
  if (external || !isFarPage) {
    return [];
  }
  const row = Temporary("row");
  return [
    { $project: { [PRIMARY_KEY]: 1 } },
    {
      $lookup: {
        from: collection,
        localField: PRIMARY_KEY,
        foreignField: PRIMARY_KEY,
        as: row,
      },
    },
    { $unwind: `$${row}` },
    { $replaceRoot: { newRoot: `$${row}` } },
  ];
}
