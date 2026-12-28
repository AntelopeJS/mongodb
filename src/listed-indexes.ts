import { type Db, type Document, MongoServerError } from "mongodb";

import { isDocument, isString } from "./implementations/database/utils";

const CATALOG_BATCH = 100;
const LIST_CATALOG = { $listCatalog: {} };
const CATALOG_FIELDS = {
  _id: 0,
  name: 1,
  type: 1,
  shard: 1,
  "md.indexes.spec": 1,
  "md.indexes.ready": 1,
};
const COLLECTION_TYPE = "collection";

/** What the index sync reads of an index that exists. */
export interface IndexInfo {
  key: Document;
  name?: string;
  unique?: unknown;
}

export interface ListedIndex extends IndexInfo {
  mayBeBuilding: boolean;
}

/** The indexes of each collection that exists, by collection name. */
export type ListedCollections = ReadonlyMap<string, ListedIndex[]>;

interface CatalogIndex {
  spec: IndexInfo;
  ready: boolean;
}

interface CatalogEntry {
  name: string;
  md: { indexes: CatalogIndex[] };
}

interface PendingListing {
  names: Set<string>;
  answer: Promise<ListedCollections | undefined>;
}

const pendingListings = new WeakMap<Db, PendingListing>();

function isIndexInfo(value: unknown): value is IndexInfo {
  return isDocument(value) && isDocument(value.key) && isString(value.name);
}

function isIndexBuild(value: unknown): value is { spec: IndexInfo } {
  return isDocument(value) && isIndexInfo(value.spec);
}

/**
 * MongoDB lists an index from the start of its build. It tells such an index apart, in a `spec` beside
 * a `buildUUID`, only on request and only in a replica set. Otherwise every index may be building.
 */
export async function ListIndexes(
  db: Db,
  collectionId: string,
): Promise<ListedIndex[]> {
  const reply = await db
    .command({ listIndexes: collectionId, includeBuildUUIDs: true })
    .catch(() => undefined);
  const listed: unknown = reply?.cursor.firstBatch;
  if (!Array.isArray(listed)) {
    const indexes = await db.collection(collectionId).indexes();
    return indexes.map((index) => ({ ...index, mayBeBuilding: true }));
  }
  const isStandalone = reply?.operationTime === undefined;
  return [
    ...listed
      .filter(isIndexInfo)
      .map((index) => ({ ...index, mayBeBuilding: isStandalone })),
    ...listed
      .filter(isIndexBuild)
      .map(({ spec }) => ({ ...spec, mayBeBuilding: true })),
  ];
}

function isCatalogIndex(value: unknown): value is CatalogIndex {
  return (
    isDocument(value) &&
    isIndexInfo(value.spec) &&
    typeof value.ready === "boolean"
  );
}

function isCatalogIndexes(value: unknown): value is CatalogIndex[] {
  return Array.isArray(value) && value.every(isCatalogIndex);
}

function isCatalogEntry(value: unknown): value is CatalogEntry {
  return (
    isDocument(value) &&
    isString(value.name) &&
    value.type === COLLECTION_TYPE &&
    value.shard === undefined &&
    isDocument(value.md) &&
    isCatalogIndexes(value.md.indexes)
  );
}

function readCatalogBatch(db: Db, names: string[]): Promise<Document[]> {
  const [first, ...others] = names;
  return db
    .collection(first)
    .aggregate(
      [
        LIST_CATALOG,
        ...others.map((coll) => ({
          $unionWith: { coll, pipeline: [LIST_CATALOG] },
        })),
        { $project: CATALOG_FIELDS },
      ],
      { readPreference: "primary", readConcern: { level: "local" } },
    )
    .toArray();
}

async function readCatalog(
  db: Db,
  names: string[],
): Promise<Document[] | undefined> {
  const batches = Array.from(
    { length: Math.ceil(names.length / CATALOG_BATCH) },
    (_, batch) =>
      names.slice(batch * CATALOG_BATCH, (batch + 1) * CATALOG_BATCH),
  );
  try {
    const entries = await Promise.all(
      batches.map((batch) => readCatalogBatch(db, batch)),
    );
    return entries.flat();
  } catch (err) {
    if (!(err instanceof MongoServerError)) throw err;
    return undefined;
  }
}

/** A view answers under the name of its collection, and a sharded collection once per shard. */
async function listCollections(
  db: Db,
  names: ReadonlySet<string>,
): Promise<ListedCollections | undefined> {
  const entries = await readCatalog(db, [...names]);
  if (!entries) {
    return undefined;
  }
  const listed = new Map<string, ListedIndex[]>();
  for (const entry of entries) {
    if (
      !isCatalogEntry(entry) ||
      !names.has(entry.name) ||
      listed.has(entry.name)
    ) {
      return undefined;
    }
    listed.set(
      entry.name,
      entry.md.indexes.map(({ spec, ready }) => ({
        ...spec,
        mayBeBuilding: !ready,
      })),
    );
  }
  return listed;
}

function startListing(db: Db): PendingListing {
  const names = new Set<string>();
  const answer = new Promise<void>((resolve) => {
    process.nextTick(resolve);
  }).then(() => {
    pendingListings.delete(db);
    return listCollections(db, names);
  });
  const listing = { names, answer };
  pendingListings.set(db, listing);
  return listing;
}

/**
 * Reads which of the named collections exist, with their indexes, in one command per
 * {@link CATALOG_BATCH} names. The callers of one turn of the event loop share the commands. A listing
 * answers only the callers that asked before it was sent, so none gets a state older than its call.
 *
 * Resolves to `undefined` when the server refuses `$listCatalog`, as MongoDB 5.0 or a strict Stable
 * API does, or when a name is not one plain collection. A view over a missing collection answers
 * nothing, as a name that does not exist.
 */
export function ListCollectionIndexes(
  db: Db,
  names: string[],
): Promise<ListedCollections | undefined> {
  const listing = pendingListings.get(db) ?? startListing(db);
  for (const name of names) {
    listing.names.add(name);
  }
  return listing.answer;
}
