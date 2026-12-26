import type { Collection, Document } from "mongodb";

import { Holds } from "./group-rows";
import type { InstanceContext } from "./instance-scope";
import { DeclaredIndexFields } from "./schema";
import { INSTANCE_FIELD, isDocument, PRIMARY_KEY } from "./utils";

/**
 * Reads the rows of a list of `_id`s through the index on `_id`. Without it, MongoDB also tries each index
 * that starts with the instance. One that holds the first rows of the list first can win, and then reads
 * every row of the instance.
 */
export const ID_HINT = { [PRIMARY_KEY]: 1 };

function InstanceWithoutIndex(stage: Document): Document {
  const instanceId: unknown = stage.$match[INSTANCE_FIELD];
  const stored = { $ifNull: [`$${INSTANCE_FIELD}`, null] };
  return { $match: { $expr: { $eq: [stored, { $literal: instanceId }] } } };
}

/**
 * The stages of a query as another one nests them, where MongoDB takes no hint. A list of `_id`s then
 * leaves MongoDB the index on `_id` alone: no index serves its filter on the instance, nor a filter or
 * a sort behind the limit, which cuts no row.
 */
export function NestedStages({
  hint,
  initialFilter,
  pipeline,
}: NestedQuery): Document[] {
  if (hint !== ID_HINT) {
    return pipeline;
  }
  const [list, ...later] = pipeline.slice(initialFilter.length);
  return [
    list,
    ...initialFilter.map(InstanceWithoutIndex),
    { $limit: Number.MAX_SAFE_INTEGER },
    ...later,
  ];
}

/** Reads the collection as it is stored, through no index. */
const SCAN_HINT = { $natural: 1 };

/** How long the result of `LookAtTable` serves. An old one can slow a query, never change its rows. */
const LOOK_LIFETIME_MS = 60_000;

/** In the key of an index on every field, or on every field below one. */
const WILDCARD = "$**";

interface TableQuery {
  schemaId: string;
  tableName: string;
  pipeline: Document[];
}

interface NestedQuery {
  hint?: Document;
  initialFilter: Document[];
  pipeline: Document[];
}

interface TableLook {
  /** The instance that holds every row of the table, or undefined when several share it. */
  onlyInstance: string | null | undefined;
  indexedFields: string[];
  expiresAt: number;
}

const looks = new Map<string, TableLook>();

async function LookAtTable(
  collection: Collection,
  instanceId: string | null,
): Promise<TableLook> {
  const known = looks.get(collection.namespace);
  if (known && known.expiresAt > performance.now()) {
    return known;
  }
  const [otherRow, indexes] = await Promise.all([
    collection.findOne(
      { [INSTANCE_FIELD]: { $ne: instanceId } },
      { projection: { [INSTANCE_FIELD]: 1 } },
    ),
    collection.indexes(),
  ]);
  const look = {
    onlyInstance: otherRow ? undefined : instanceId,
    indexedFields: indexes.flatMap(({ key }) => Object.keys(key)),
    expiresAt: performance.now() + LOOK_LIFETIME_MS,
  };
  looks.set(collection.namespace, look);
  return look;
}

function operandKeys(stage: Document, operator: "$match" | "$sort"): string[] {
  const operand: unknown = stage[operator];
  return isDocument(operand) ? Object.keys(operand) : [];
}

/**
 * Whether the stages filter on expressions or sort, and nothing else selects rows first. A filter on
 * keys comes from a list of keys, which names an index.
 */
function SearchesRows(stages: Document[]): boolean {
  const [first = {}] = stages;
  return (
    ("$match" in first || "$sort" in first) &&
    stages.every((stage) =>
      operandKeys(stage, "$match").every((key) => key === "$expr"),
    )
  );
}

/** Whether a filter or the sort of `stages` reads one of `fields`, so an index that holds it may serve them. */
function MayUseIndexOn(fields: string[], stages: Document[]): boolean {
  const filters = stages.filter((stage) => "$match" in stage);
  return fields.some((field) => {
    const paths = [`$${field}`, `$$ROOT.${field}`];
    const readsField = (text: string) =>
      paths.some((path) => text === path || text.startsWith(`${path}.`));
    return (
      field.includes(WILDCARD) ||
      Holds(filters, readsField) ||
      stages.some((stage) => operandKeys(stage, "$sort")[0] === field)
    );
  });
}

/**
 * The hint of a query that filters or sorts the rows of `instance` on fields that no index holds. It
 * reads every row of the instance. When they are all the rows of the table, a scan reads them faster than
 * an index on the instance. Undefined leaves the choice to MongoDB.
 */
export async function ScanHint(
  collection: Collection,
  { schemaId, tableName, pipeline: [, ...stages] }: TableQuery,
  instance: InstanceContext,
): Promise<Document | undefined> {
  const declaredFields = [
    PRIMARY_KEY,
    ...DeclaredIndexFields(schemaId, tableName),
  ];
  if (
    instance.kind === "cross" ||
    !SearchesRows(stages) ||
    MayUseIndexOn(declaredFields, stages)
  ) {
    return undefined;
  }
  const { instanceId } = instance;
  const look = await LookAtTable(collection, instanceId).catch(() => undefined);
  const isScan =
    look?.onlyInstance === instanceId &&
    !MayUseIndexOn(look.indexedFields, stages);
  return isScan ? SCAN_HINT : undefined;
}
