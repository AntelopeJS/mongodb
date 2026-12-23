import { expect } from "chai";
import type { Collection, Document, Timestamp } from "mongodb";
import type { SchemaDefinition } from "@antelopejs/interface-database/schema";

import * as connection from "../connection";
import { collectionName } from "../implementations/database/utils";

const SCHEMA_ID = "index-upgrade";
const TABLE = "tickets";
const COLLECTION = collectionName(SCHEMA_ID, TABLE);
const ROWS = 200;

const definition: SchemaDefinition = {
  [TABLE]: {
    fields: {},
    indexes: {
      status: { crossInstance: true },
      code: { unique: true },
      byOwner: { fields: ["owner", "status"] },
    },
  },
};

/** The keys an index leads with to serve each declared index. */
const DECLARED_KEYS = [
  ["_instance", "status"],
  ["status"],
  ["_instance", "code"],
  ["_instance", "owner", "status"],
];

/** The indexes the versions up to 1.9.2 build for `definition`, and look for when they start. */
const PUBLISHED_INDEXES: [string, string[], boolean][] = [
  ["status__i", ["_instance", "status"], false],
  ["status", ["status"], false],
  ["code__i", ["_instance", "code"], true],
  ["byOwner__i", ["_instance", "owner", "status"], false],
];

/** The keys of each index of the collection, by index name. */
type Indexes = Map<string, string[]>;

interface BuiltIndex {
  name: string;
  key: Document;
}

/** What the oplog records of an index the server dropped, or of those it built. */
type IndexChange =
  | { dropIndexes: string; index: string }
  | { commitIndexBuild: string; indexes: BuiltIndex[] }
  | ({ createIndexes: string } & BuiltIndex);

interface OplogEntry {
  ts: Timestamp;
  o: IndexChange;
}

async function tickets(): Promise<Collection> {
  return connection.GetCollection(COLLECTION);
}

async function startPublishedVersion() {
  const collection = await tickets();
  for (const [name, fields, unique] of PUBLISHED_INDEXES) {
    await collection.createIndex(fields, { name, unique });
  }
}

function startThisVersion(): Promise<void> {
  return connection.InitializeSchema(SCHEMA_ID, definition);
}

async function currentIndexes(): Promise<Indexes> {
  const indexes = await (await tickets()).indexes();
  return new Map(
    indexes.map((index): [string, string[]] => [
      String(index.name),
      Object.keys(index.key),
    ]),
  );
}

async function oplog(): Promise<Collection<OplogEntry>> {
  return (await connection.GetDatabase()).client
    .db("local")
    .collection<OplogEntry>("oplog.rs");
}

async function lastWrite(): Promise<Timestamp> {
  const [entry] = await (
    await oplog()
  )
    .find()
    .sort({ $natural: -1 })
    .limit(1)
    .toArray();
  return entry.ts;
}

/** The index builds and drops the server committed on the collection after `since`, in order. */
async function indexChanges(since: Timestamp): Promise<IndexChange[]> {
  const entries = await (
    await oplog()
  )
    .find({
      ts: { $gt: since },
      $or: ["createIndexes", "commitIndexBuild", "dropIndexes"].map(
        (command) => ({ [`o.${command}`]: COLLECTION }),
      ),
    })
    .toArray();
  return entries.map((entry) => entry.o);
}

/** Runs `start`, and answers the indexes the collection had before it and after each change it made. */
async function indexMoments(start: () => Promise<void>): Promise<Indexes[]> {
  const moments = [await currentIndexes()];
  const since = await lastWrite();
  await start();
  for (const change of await indexChanges(since)) {
    const indexes = new Map(moments[moments.length - 1]);
    if ("dropIndexes" in change) {
      indexes.delete(change.index);
    } else {
      const built = "indexes" in change ? change.indexes : [change];
      for (const { name, key } of built) {
        indexes.set(name, Object.keys(key));
      }
    }
    moments.push(indexes);
  }
  return moments;
}

/** The declared keys no index of `indexes` leads with. */
function unserved(indexes: Indexes): string[][] {
  return DECLARED_KEYS.filter(
    (wanted) =>
      ![...indexes.values()].some((keys) =>
        wanted.every((field, position) => keys[position] === field),
      ),
  );
}

describe("a start on the indexes of the published version", () => {
  beforeEach(async () => {
    const collection = await tickets();
    await collection.drop().catch(() => undefined);
    await collection.insertMany(
      Array.from({ length: ROWS }, (_, position) => ({
        _instance: null,
        status: `status-${position % 3}`,
        owner: `owner-${position % 7}`,
        code: `code-${position}`,
      })),
    );
    await startPublishedVersion();
  });

  after(async () => {
    await (await tickets()).drop();
  });

  it("leaves no moment without an index on each declared field", async () => {
    const moments = await indexMoments(startThisVersion);

    expect(moments.length).to.be.greaterThan(1);
    expect(moments.map(unserved)).to.deep.equal(moments.map(() => []));
    expect(await currentIndexes()).to.deep.equal(
      new Map([
        ["_id_", ["_id"]],
        ["_instance", ["_instance"]],
        ["status__i__id", ["_instance", "status", "_id"]],
        ["status__id", ["status", "_id"]],
        ["code__i", ["_instance", "code"]],
        ["byOwner__i__id", ["_instance", "owner", "status", "_id"]],
      ]),
    );
  });

  it("changes no index the second time", async () => {
    await startThisVersion();

    expect(await indexMoments(startThisVersion)).to.have.length(1);
  });

  it("takes turns with the published version, and drops only the indexes that one builds", async () => {
    await startThisVersion();
    const upgraded = await currentIndexes();

    const rollback = await indexMoments(startPublishedVersion);
    const upgrade = await indexMoments(startThisVersion);

    expect([...rollback, ...upgrade].flatMap(unserved)).to.deep.equal([]);
    expect(upgrade[upgrade.length - 1]).to.deep.equal(upgraded);
    expect(
      upgrade.map((indexes) =>
        [...upgraded.keys()].every((name) => indexes.has(name)),
      ),
    ).to.deep.equal(upgrade.map(() => true));
  });
});
