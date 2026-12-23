import type { Document } from "mongodb";
import { CROSS_INSTANCE } from "@antelopejs/interface-database/schema";

import { type ExternalCollection, LeadsAnIndex } from "./external-descriptor";
import type { ResolvedIndex } from "./indexes";

/** A query on a table, as far as the stages decoded so far. */
interface TableQuery {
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
