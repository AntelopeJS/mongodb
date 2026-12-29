import type { Collection, Document, Hint, MongoServerError } from "mongodb";

import { INSTANCE_INDEX } from "../../connection";
import { Holds } from "./group-rows";
import type { InstanceContext } from "./instance-scope";
import { DeclaredIndexFields } from "./schema";
import {
  HasValue,
  INSTANCE_FIELD,
  isDocument,
  NamesField,
  PRIMARY_KEY,
  Temporary,
} from "./utils";

/**
 * Reads the rows of a list of `_id`s through the index on `_id`. Without it, MongoDB also tries each index
 * that starts with the instance. One that holds the first rows of the list first can win, and then reads
 * every row of the instance.
 */
export const ID_HINT = { [PRIMARY_KEY]: 1 };

/** Whether the document at `root` passes `stage`, the filter on an instance, as an expression. */
function IsOfInstance(root: string, stage: Document): Document {
  const instanceId: unknown = stage.$match[INSTANCE_FIELD];
  const stored = { $ifNull: [`${root}.${INSTANCE_FIELD}`, null] };
  return { $eq: [stored, { $literal: instanceId }] };
}

function InstanceWithoutIndex(stage: Document): Document {
  return { $match: { $expr: IsOfInstance("$$ROOT", stage) } };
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

/** The fields `stage` keeps, `_id` included, when all it does is keep whole top-level ones. */
function PluckedFields(stage: Document): string[] | undefined {
  const kept: unknown = stage.$project;
  const names = isDocument(kept) ? Object.keys(kept) : [];
  const isPluck =
    isDocument(kept) &&
    names.length > 0 &&
    names.every((name) => kept[name] === 1 && NamesField(name));
  return isPluck ? [PRIMARY_KEY, ...names] : undefined;
}

/** `document` cut down to the fields `names`, in the order they are stored. */
function Plucked(document: string, names: string[]): Document {
  return {
    $arrayToObject: {
      $filter: {
        input: { $objectToArray: document },
        as: "field",
        cond: { $in: ["$$field.k", names] },
      },
    },
  };
}

/**
 * The documents of `right` among `matches`, those a `$lookup` read by their `_id` alone, as an
 * expression. Undefined when the query does more than select an instance and pluck fields.
 */
function SelectedAmong(
  matches: string,
  { initialFilter, pipeline }: NestedQuery,
): Document | undefined {
  const [pluck, ...others] = pipeline.slice(initialFilter.length);
  const names = pluck && PluckedFields(pluck);
  if (others.length > 0 || (pluck && !names)) {
    return undefined;
  }
  const cond = {
    $and: [
      { $gt: [`$$this.${PRIMARY_KEY}`, null] },
      ...initialFilter.map((stage) => IsOfInstance("$$this", stage)),
    ],
  };
  const selected = {
    $sortArray: {
      input: { $filter: { input: matches, cond } },
      sortBy: { [PRIMARY_KEY]: 1 },
    },
  };
  return names
    ? { $map: { input: selected, in: Plucked("$$this", names) } }
    : selected;
}

/**
 * The stages that write to `as` the documents of `right` whose stored key the local one names, through
 * an index. MongoDB plans and runs the pipeline of a `$lookup` again for each document it joins, which
 * costs several times the read itself, so a join on `_id`, which reads one document for each key, goes
 * without one when it can.
 */
export function MatchStoredRows(
  right: NestedQuery & { collection: string },
  { localField, foreignField, as }: LookupFields,
): Document[] {
  const lookup = { from: right.collection, localField, foreignField, as };
  const selected =
    foreignField === PRIMARY_KEY ? SelectedAmong(`$${as}`, right) : undefined;
  return selected
    ? [{ $lookup: lookup }, { $addFields: { [as]: selected } }]
    : [
        {
          $lookup: {
            ...lookup,
            pipeline: [HasValue(foreignField), ...right.pipeline],
          },
        },
      ];
}

/** The stages that write to `as` the rows `right` answers whose key the local one names. */
export function MatchAnsweredRows(
  right: Pick<NestedQuery, "pipeline"> & { collection: string },
  { localField, foreignField, as }: LookupFields,
): Document[] {
  const keys = Temporary("keys");
  const local = `$${localField}`;
  return [
    {
      $lookup: {
        from: right.collection,
        let: { [keys]: { $cond: [{ $isArray: local }, local, [local]] } },
        pipeline: [
          ...right.pipeline,
          HasValue(foreignField),
          { $match: { $expr: { $in: [`$${foreignField}`, `$$${keys}`] } } },
        ],
        as,
      },
    },
  ];
}

/** Reads the collection as it is stored, through no index. */
const SCAN_HINT = { $natural: 1 };

const BAD_VALUE_CODE = 2;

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

/** The fields a `$lookup` compares, and the one it writes. */
export interface LookupFields {
  localField: string;
  foreignField: string;
  as: string;
}

interface TableLook {
  /** The instance that holds every row of the table, or undefined when several share it. */
  onlyInstance: string | null | undefined;
  hasInstanceIndex: boolean;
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
    hasInstanceIndex: indexes.some(({ name }) => name === INSTANCE_INDEX.name),
    indexedFields: indexes.flatMap(({ key }) => Object.keys(key)),
    expiresAt: performance.now() + LOOK_LIFETIME_MS,
  };
  looks.set(collection.namespace, look);
  return look;
}

/**
 * Whether MongoDB refused a read for its hint, as it does when the index is gone or still being built.
 * The next query then looks at the table again.
 */
export function ForgetRefusedHint(
  collection: Collection,
  hint: Hint | undefined,
  error: MongoServerError,
): boolean {
  const isRefusal = hint !== undefined && error.code === BAD_VALUE_CODE;
  if (isRefusal) {
    looks.delete(collection.namespace);
  }
  return isRefusal;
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
 * an index. Else the index on the instance alone reads them, and MongoDB does not first try each index
 * that starts with the instance. Undefined leaves the choice to MongoDB.
 */
export async function SearchHint(
  collection: Collection,
  { schemaId, tableName, pipeline: [, ...stages] }: TableQuery,
  instance: InstanceContext,
): Promise<Hint | undefined> {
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
  if (!look || MayUseIndexOn(look.indexedFields, stages)) {
    return undefined;
  }
  if (look.onlyInstance === instanceId) {
    return SCAN_HINT;
  }
  return look.hasInstanceIndex ? INSTANCE_INDEX.name : undefined;
}
