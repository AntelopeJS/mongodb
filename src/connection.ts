import {
  type Collection,
  type Db,
  type IndexDescription,
  MongoClient,
  type MongoClientOptions,
  MongoServerError,
} from "mongodb";

import {
  BOOKKEEPING_COLLECTION,
  collectionName,
  INSTANCE_FIELD,
  instanceIndexName,
  PRIMARY_KEY,
  tieBreakIndexName,
} from "./implementations/database/utils";
import { IsExternal } from "./config";
import {
  type IndexInfo,
  ListCollectionIndexes,
  type ListedIndex,
  ListIndexes,
} from "./listed-indexes";
import { WithSettlingConnections } from "./settling-connection";

const BOOKKEEPING_INDEX = "schemaId_instanceId";
const NAMESPACE_EXISTS_CODE = 48;
const UNAUTHORIZED_CODE = 13;
const INDEX_NOT_FOUND_CODE = 27;
const INVALID_OPTIONS_CODE = 72;
const INDEX_OPTIONS_CONFLICT_CODE = 85;
const TABLE_CONCURRENCY = 8;
const COLLECTION_OPTIONS = {
  changeStreamPreAndPostImages: { enabled: true },
} as const;

let configuredDatabase: string | undefined;
let atomicDatabase: Db | undefined;
let connectedClient: MongoClient | undefined;
let registeredInternal:
  | typeof import("@antelopejs/interface-mongodb").internal
  | undefined;
let resolveDatabase: (db: Db) => void = () => undefined;
let databasePromise = PendingDatabase();

function PendingDatabase(): Promise<Db> {
  return new Promise((resolve) => {
    resolveDatabase = resolve;
  });
}

export async function Connect(
  url: string,
  database: string,
  options?: MongoClientOptions,
) {
  await Disconnect();
  const clientOptions = WithSettlingConnections(options);
  const mongoClient = await MongoClient.connect(url, clientOptions);
  connectedClient = mongoClient;
  configuredDatabase = database;
  resolveDatabase(mongoClient.db(database));
  if (IsExternal()) {
    return;
  }
  const { internal } = await import("@antelopejs/interface-mongodb");
  internal.connected = true;
  internal.SetClient(mongoClient);
  registeredInternal = internal;
  atomicDatabase = new MongoClient(url, {
    ...clientOptions,
    retryWrites: false,
    retryReads: false,
  }).db(database);
}

export async function Disconnect() {
  await atomicDatabase?.client.close();
  atomicDatabase = undefined;
  await connectedClient?.close();
  if (connectedClient) {
    databasePromise = PendingDatabase();
  }
  connectedClient = undefined;
  if (registeredInternal?.connected) {
    registeredInternal.connected = false;
    void registeredInternal.UnsetClient();
  }
  registeredInternal = undefined;
  configuredDatabase = undefined;
}

export function GetConfiguredDatabaseName(): string {
  if (!configuredDatabase) {
    throw new Error(
      "MongoDB adapter is not connected: call construct({ url, database }) first",
    );
  }
  return configuredDatabase;
}

export async function GetCollection(collection: string): Promise<Collection> {
  return (await GetDatabase()).collection(collection);
}

export function GetAtomicCollection(collection: string): Collection {
  GetConfiguredDatabaseName();
  if (!atomicDatabase) {
    throw new Error("MongoDB atomic mutation client is not configured");
  }
  return atomicDatabase.collection(collection);
}

/** The database this instance serves, once connected. */
export async function GetDatabase(): Promise<Db> {
  GetConfiguredDatabaseName();
  return databasePromise;
}

interface IndexDefinition {
  fields?: string[];
  crossInstance?: boolean;
  unique?: boolean;
}

export interface TableDefinition {
  indexes: Record<string, IndexDefinition>;
}

export interface SchemaDefinition {
  [tableName: string]: TableDefinition;
}

interface PhysicalIndex {
  name: string;
  formerName?: string;
  fields: string[];
  isUnique: boolean;
}

export const INSTANCE_INDEX: PhysicalIndex = {
  name: "_instance",
  fields: [INSTANCE_FIELD],
  isUnique: false,
};

function isServerError(err: unknown, code: number): err is MongoServerError {
  return err instanceof MongoServerError && err.code === code;
}

function isNamespaceExistsError(err: unknown): err is MongoServerError {
  return isServerError(err, NAMESPACE_EXISTS_CODE);
}

/**
 * Creates the collection with pre-images. When another writer created it since the listing with
 * other options, turns them on with `collMod`, or keeps it as it is when the account may not run
 * `collMod`, as a `readWrite` one may not: `RequirePreImages` then refuses a scoped feed on it. A view
 * refuses these options too, and the listing of its indexes then says that it is a view.
 */
async function ensureCollection(
  db: Db,
  collectionId: string,
  existingCollections: Set<string>,
) {
  if (existingCollections.has(collectionId)) {
    return;
  }
  try {
    await db.createCollection(collectionId, COLLECTION_OPTIONS);
  } catch (err) {
    if (!isNamespaceExistsError(err)) throw err;
    await db
      .command({ collMod: collectionId, ...COLLECTION_OPTIONS })
      .catch((refusal: unknown) => {
        if (
          !isServerError(refusal, UNAUTHORIZED_CODE) &&
          !isServerError(refusal, INVALID_OPTIONS_CODE)
        )
          throw refusal;
      });
  }
}

/**
 * `_id` ends the keys of an index that is not unique, so the index serves a sort that breaks its
 * ties on `_id`. It has a name of its own, so it can stand beside the index without `_id` that
 * versions up to 1.9.2 build.
 */
function physicalIndex(
  name: string,
  fields: string[],
  isUnique: boolean,
): PhysicalIndex {
  const tieBreakName = tieBreakIndexName(name);
  return isUnique || fields.includes(PRIMARY_KEY)
    ? { name, formerName: tieBreakName, fields, isUnique }
    : {
        name: tieBreakName,
        formerName: name,
        fields: [...fields, PRIMARY_KEY],
        isUnique,
      };
}

/**
 * Uniqueness holds per instance, so only the instance-prefixed index enforces
 * it; the cross-instance one would refuse a key another instance holds.
 */
function physicalIndexes(
  indexId: string,
  index: IndexDefinition,
): PhysicalIndex[] {
  const fields = index.fields ?? [indexId];
  const instancePrefixed = physicalIndex(
    instanceIndexName(indexId),
    [INSTANCE_FIELD, ...fields],
    index.unique === true,
  );
  if (!index.crossInstance) {
    return [instancePrefixed];
  }
  return [instancePrefixed, physicalIndex(indexId, fields, false)];
}

function fieldsKey(fields: string[]): string {
  return fields.join(",");
}

function declaredKey(fields: string[]): string {
  return fieldsKey(
    fields.at(-1) === PRIMARY_KEY ? fields.slice(0, -1) : fields,
  );
}

async function dropIndexesIfPresent(
  collection: Collection,
  indexes: IndexInfo[],
  signal?: AbortSignal,
) {
  for (const { name } of indexes) {
    signal?.throwIfAborted();
    try {
      await collection.dropIndex(String(name));
    } catch (err) {
      if (!isServerError(err, INDEX_NOT_FOUND_CODE)) throw err;
    }
  }
}

/**
 * Error 85 means an index on the same keys already exists under another name
 * (concurrent initialization, or another declared index with these fields): it
 * serves the same queries.
 */
async function createIndexIfAbsent(
  collection: Collection,
  wanted: PhysicalIndex,
) {
  try {
    await collection.createIndex(wanted.fields, {
      name: wanted.name,
      unique: wanted.isUnique,
    });
  } catch (err) {
    if (!isServerError(err, INDEX_OPTIONS_CONFLICT_CODE)) throw err;
  }
}

function servesWanted(index: IndexInfo, wanted: PhysicalIndex): boolean {
  return (
    fieldsKey(Object.keys(index.key)) === fieldsKey(wanted.fields) &&
    (index.unique === true) === wanted.isUnique
  );
}

function isReplacedBy(index: IndexInfo, wanted: PhysicalIndex): boolean {
  return (
    index.name === wanted.name ||
    index.name === wanted.formerName ||
    (declaredKey(Object.keys(index.key)) === declaredKey(wanted.fields) &&
      (index.unique === true) !== wanted.isUnique)
  );
}

function indexDescription(index: PhysicalIndex): IndexDescription {
  return {
    key: new Map(index.fields.map((field) => [field, 1 as const])),
    name: index.name,
    unique: index.isUnique,
  };
}

/**
 * Creates the indexes in one round trip. The server refuses the whole batch
 * when one index fails, so a failed batch creates them one by one: an error-85
 * index is tolerated, and the indexes before a failing one stay built.
 */
async function createIndexesTogether(
  collection: Collection,
  wantedIndexes: PhysicalIndex[],
  signal?: AbortSignal,
) {
  if (wantedIndexes.length === 0) {
    return;
  }
  signal?.throwIfAborted();
  try {
    await collection.createIndexes(wantedIndexes.map(indexDescription));
  } catch (err) {
    if (!(err instanceof MongoServerError)) throw err;
    for (const wanted of wantedIndexes) {
      signal?.throwIfAborted();
      await createIndexIfAbsent(collection, wanted);
    }
  }
}

/**
 * Resolves once a finished index serves each wanted one. MongoDB also lists an index that another
 * instance still builds, and refuses at once the same keys under another name. A request for the
 * listed index waits for the end of its build, and builds the index when that build failed.
 */
async function finishIndexes(
  collection: Collection,
  wantedIndexes: PhysicalIndex[],
) {
  const current = await collection.indexes();
  const serving = wantedIndexes.map(
    (wanted) =>
      current.find((index) => servesWanted(index, wanted)) ??
      indexDescription(wanted),
  );
  await collection.createIndexes([...new Set(serving)]);
}

/** What an index sync changes: an index in `blocking` holds the name of a missing one. */
interface IndexChanges {
  missing: PhysicalIndex[];
  blocking: IndexInfo[];
  former: IndexInfo[];
  awaited: PhysicalIndex[];
}

function indexChanges(
  existing: ListedIndex[],
  table: TableDefinition,
): IndexChanges {
  const wantedIndexes = [
    INSTANCE_INDEX,
    ...Object.entries(table.indexes).flatMap(([indexId, index]) =>
      physicalIndexes(indexId, index),
    ),
  ];
  const missing = wantedIndexes.filter(
    (wanted) => !existing.some((index) => servesWanted(index, wanted)),
  );
  const replaced = existing.filter(
    (index) =>
      wantedIndexes.some((wanted) => isReplacedBy(index, wanted)) &&
      !wantedIndexes.some((wanted) => servesWanted(index, wanted)),
  );
  const holdsWantedName = (index: IndexInfo) =>
    missing.some((wanted) => index.name === wanted.name);
  const former = replaced.filter((index) => !holdsWantedName(index));
  const awaited = wantedIndexes.filter(
    (wanted) =>
      former.length > 0 ||
      (wanted.isUnique &&
        existing.some(
          (index) => index.mayBeBuilding && servesWanted(index, wanted),
        )),
  );
  return {
    missing,
    blocking: replaced.filter(holdsWantedName),
    former,
    awaited,
  };
}

function isSynced(existing: ListedIndex[], table: TableDefinition): boolean {
  const changes = indexChanges(existing, table);
  return Object.values(changes).every((indexes) => indexes.length === 0);
}

/**
 * Builds the missing indexes before it drops those they replace, so a query of this version or of
 * the one before always finds an index on the declared fields. Only an index that holds the name of
 * a missing one goes first, since MongoDB refuses to build a second index under a name. It ends once
 * every unique index is finished, whichever instance builds it.
 */
async function syncIndexes(
  db: Db,
  collectionId: string,
  table: TableDefinition,
  signal?: AbortSignal,
) {
  const collection = db.collection(collectionId);
  const existing = await ListIndexes(db, collectionId);
  signal?.throwIfAborted();
  const { missing, blocking, former, awaited } = indexChanges(existing, table);
  await dropIndexesIfPresent(collection, blocking, signal);
  await createIndexesTogether(collection, missing, signal);
  if (awaited.length === 0) {
    return;
  }
  signal?.throwIfAborted();
  await finishIndexes(collection, awaited);
  await dropIndexesIfPresent(collection, former, signal);
}

async function initializeTable(
  db: Db,
  mongoCollection: string,
  table: TableDefinition,
  existingCollections: Set<string>,
  signal?: AbortSignal,
) {
  signal?.throwIfAborted();
  await ensureCollection(db, mongoCollection, existingCollections);
  await syncIndexes(db, mongoCollection, table, signal);
}

/**
 * Creates the collections and indexes the schema misses. One listing tells which tables miss nothing;
 * the others, or every table when there is no such listing, are listed again one by one.
 */
export async function InitializeSchema(
  schemaId: string,
  schema: SchemaDefinition,
  signal?: AbortSignal,
) {
  const db = await GetDatabase();
  const listed = await ListCollectionIndexes(
    db,
    Object.keys(schema).map((tableId) => collectionName(schemaId, tableId)),
  );
  signal?.throwIfAborted();
  const existingCollections = new Set(
    listed?.keys() ??
      (await db.listCollections().toArray()).map(({ name }) => name),
  );
  const tables = Object.entries(schema)
    .filter(([tableId, table]) => {
      const indexes = listed?.get(collectionName(schemaId, tableId));
      return !indexes || !isSynced(indexes, table);
    })
    [Symbol.iterator]();
  const failures: unknown[] = [];
  const work = async () => {
    for (const [tableId, table] of tables) {
      if (failures.length > 0) return;
      await initializeTable(
        db,
        collectionName(schemaId, tableId),
        table,
        existingCollections,
        signal,
      ).catch((err: unknown) => {
        failures.push(err);
      });
    }
  };
  await Promise.all(Array.from({ length: TABLE_CONCURRENCY }, work));
  if (failures.length > 0) throw failures[0];
}

export async function EnsureBookkeepingCollection() {
  const db = await GetDatabase();
  const existing = new Set(
    (await db.listCollections().toArray()).map((c) => c.name),
  );
  if (!existing.has(BOOKKEEPING_COLLECTION)) {
    try {
      await db.createCollection(BOOKKEEPING_COLLECTION);
    } catch (err) {
      if (!isNamespaceExistsError(err)) throw err;
    }
  }
  const collection = db.collection(BOOKKEEPING_COLLECTION);
  const indexes = await collection.indexes();
  const hasIndex = indexes.some((idx) => idx.name === BOOKKEEPING_INDEX);
  if (!hasIndex) {
    await collection.createIndex(
      { schemaId: 1, instanceId: 1 },
      { name: BOOKKEEPING_INDEX, unique: true },
    );
  }
}
