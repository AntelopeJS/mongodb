import sinon from "sinon";
import { expect } from "chai";
import assert from "node:assert/strict";
import type { Collection, Document } from "mongodb";
import { Logging } from "@antelopejs/interface-core/logging";
import { type Query, ValueProxy } from "@antelopejs/interface-database";
import {
  CROSS_INSTANCE,
  Schema,
  type SchemaDefinition,
} from "@antelopejs/interface-database/schema";

import * as connection from "../connection";
import { Schemas } from "../implementations/database/schema";
import { SelectionQuery } from "../implementations/database/selection";
import {
  collectionName,
  instanceIndexName,
  tieBreakIndexName,
} from "../implementations/database/utils";

interface Person {
  _id: string;
  email: string;
  firstName: string;
  lastName: string;
  age: number;
  category: string;
  nickname: string;
  badge: string;
  skills: string[];
}

type SelectionKey = string | number | boolean;

interface PeopleTables {
  people: Person;
}

const SCHEMA_ID = "prefixed-indexes";
const CONCURRENT_SCHEMA_ID = "prefixed-indexes-concurrent";
const LEGACY_SCHEMA_ID = "prefixed-indexes-legacy";
const SHARED_FIELDS_SCHEMA_ID = "prefixed-indexes-shared-fields";
const UNINDEXED_SCHEMA_ID = "prefixed-indexes-unindexed";
const WARNING_SCHEMA_ID = "prefixed-indexes-warning";
const UNKNOWN_SCHEMA_ID = "prefixed-indexes-unknown";
const TABLE = "people";
const TENANT = "tenant-one";
const OTHER_TENANT = "tenant-two";
const DEFAULT_TENANT = "default";
const PEOPLE_PER_TENANT = 40;
const CONCURRENT_INITIALIZATIONS = 4;
const INSTANCE_INDEX = "_instance";
const PRIMARY_INDEX = "_id_";
const BLOCKING_SORT = "a blocking sort";

function peopleDefinition(): SchemaDefinition {
  return {
    [TABLE]: {
      fields: {},
      indexes: {
        email: {},
        age: {},
        byNickname: { fields: ["nickname"] },
        fullName: { fields: ["lastName", "firstName"] },
        category: { crossInstance: true },
        badge: { unique: true, crossInstance: true },
        skills: { multi: true },
      },
    },
  };
}

/** The physical index that serves the queries of one instance on a declared index that is not unique. */
function prefixedIndexName(indexId: string): string {
  return tieBreakIndexName(instanceIndexName(indexId));
}

const definition = peopleDefinition();

function person(tenant: string, position: number): Person {
  return {
    _id: `${tenant}-${position}`,
    email: `person-${position}@${tenant}.test`,
    firstName: `first-${position}`,
    lastName: `last-${position % 4}`,
    age: position,
    category: `category-${position}`,
    nickname: `nickname-${position}`,
    badge: `badge-${position}`,
    skills: [`skill-${position % 3}`, `skill-${position % 5}`],
  };
}

function people(tenant: string): Person[] {
  return Array.from({ length: PEOPLE_PER_TENANT }, (_, position) =>
    person(tenant, position),
  );
}

async function peopleCollection(schemaId: string): Promise<Collection> {
  return connection.GetCollection(collectionName(schemaId, TABLE));
}

async function dropPeopleCollection(schemaId: string) {
  const collection = await peopleCollection(schemaId);
  await collection.drop().catch(() => undefined);
}

async function indexKeysByName(
  schemaId: string,
): Promise<Record<string, Document>> {
  const collection = await peopleCollection(schemaId);
  const indexes = await collection.indexes();
  return Object.fromEntries(
    indexes.map((index): [string, Document] => [String(index.name), index.key]),
  );
}

function isPlanNode(value: unknown): value is Document {
  return value !== null && typeof value === "object";
}

function isIndexName(value: unknown): value is string {
  return typeof value === "string";
}

function collectIndexNames(plan: Document, found: Set<string>) {
  for (const [key, value] of Object.entries(plan)) {
    if (key === "indexName" && isIndexName(value)) {
      found.add(value);
    } else if (key === "stage" && value === "SORT") {
      found.add(BLOCKING_SORT);
    } else if (isPlanNode(value)) {
      collectIndexNames(value, found);
    }
  }
}

function collectWinningIndexes(explain: Document, found: Set<string>) {
  for (const [key, value] of Object.entries(explain)) {
    if (!isPlanNode(value)) {
      continue;
    }
    if (key === "winningPlan") {
      collectIndexNames(value, found);
    } else {
      collectWinningIndexes(value, found);
    }
  }
}

/** The indexes the plan of a query reads, and `BLOCKING_SORT` when it sorts what they answer. */
async function usedIndexes(query: Query<unknown>): Promise<string[]> {
  const selection = await SelectionQuery.decode(query.build());
  const collection = await connection.GetCollection(selection.collection);
  const explain = await collection.aggregate(selection.pipeline).explain();
  const found = new Set<string>();
  collectWinningIndexes(explain, found);
  return [...found];
}

function tupleKey(...values: string[]): ValueProxy<SelectionKey> {
  return ValueProxy.constant(values).cast<SelectionKey>();
}

function sortedIds(documents: Person[]): string[] {
  return documents.map((document) => document._id).sort();
}

let schema: Schema<PeopleTables>;
let indexedSchemaSetup: Promise<Schema<PeopleTables>> | undefined;

async function seedPeople(
  schemaId: string,
  schemaDefinition: SchemaDefinition,
): Promise<Schema<PeopleTables>> {
  await dropPeopleCollection(schemaId);
  const seeded = new Schema<PeopleTables>(schemaId, schemaDefinition);
  await connection.InitializeSchema(schemaId, schemaDefinition);
  await seeded.instance(TENANT).table(TABLE).insert(people(TENANT)).run();
  await seeded
    .instance(OTHER_TENANT)
    .table(TABLE)
    .insert(people(OTHER_TENANT))
    .run();
  await seeded.instance().table(TABLE).insert(people(DEFAULT_TENANT)).run();
  return seeded;
}

function seedIndexedSchema(): Promise<Schema<PeopleTables>> {
  return seedPeople(SCHEMA_ID, definition);
}

function indexedSchema(): Promise<Schema<PeopleTables>> {
  indexedSchemaSetup ??= seedIndexedSchema();
  return indexedSchemaSetup;
}

describe("instance-prefixed indexes: index synchronization", () => {
  before(async () => {
    schema = await indexedSchema();
  });

  afterEach(() => sinon.restore());

  it("leads every declared index with the instance field, and ends it with _id unless it is unique", async () => {
    const keys = await indexKeysByName(SCHEMA_ID);

    expect(keys[prefixedIndexName("email")]).to.deep.equal({
      _instance: 1,
      email: 1,
      _id: 1,
    });
    expect(keys[prefixedIndexName("fullName")]).to.deep.equal({
      _instance: 1,
      lastName: 1,
      firstName: 1,
      _id: 1,
    });
    expect(keys[instanceIndexName("badge")]).to.deep.equal({
      _instance: 1,
      badge: 1,
    });
  });

  it("adds the single-field instance index to tables with and without declared indexes", async () => {
    await dropPeopleCollection(UNINDEXED_SCHEMA_ID);
    const unindexed: SchemaDefinition = {
      [TABLE]: { fields: {}, indexes: {} },
    };

    await connection.InitializeSchema(UNINDEXED_SCHEMA_ID, unindexed);

    expect(await indexKeysByName(UNINDEXED_SCHEMA_ID)).to.deep.equal({
      [PRIMARY_INDEX]: { _id: 1 },
      [INSTANCE_INDEX]: { _instance: 1 },
    });
    expect((await indexKeysByName(SCHEMA_ID))[INSTANCE_INDEX]).to.deep.equal({
      _instance: 1,
    });
  });

  it("adds the unprefixed index only for crossInstance indexes", async () => {
    const keys = await indexKeysByName(SCHEMA_ID);

    expect(keys[tieBreakIndexName("category")]).to.deep.equal({
      category: 1,
      _id: 1,
    });
    expect(keys[prefixedIndexName("category")]).to.deep.equal({
      _instance: 1,
      category: 1,
      _id: 1,
    });
    expect(keys).not.to.have.any.keys(
      ...["email", "age", "fullName"].map(tieBreakIndexName),
    );
  });

  it("tolerates concurrent initializations of the same collection", async () => {
    await dropPeopleCollection(CONCURRENT_SCHEMA_ID);

    await Promise.all(
      Array.from({ length: CONCURRENT_INITIALIZATIONS }, () =>
        connection.InitializeSchema(CONCURRENT_SCHEMA_ID, definition),
      ),
    );

    const keys = await indexKeysByName(CONCURRENT_SCHEMA_ID);
    expect(keys).to.have.all.keys(
      PRIMARY_INDEX,
      INSTANCE_INDEX,
      ...["category", "badge"].map(tieBreakIndexName),
      ...["email", "age", "byNickname", "fullName", "category", "skills"].map(
        prefixedIndexName,
      ),
      instanceIndexName("badge"),
    );
  });

  it("leaves legacy unprefixed and instance indexes in place", async () => {
    await dropPeopleCollection(LEGACY_SCHEMA_ID);
    const collection = await peopleCollection(LEGACY_SCHEMA_ID);
    await collection.createIndex(["email"], { name: "email" });
    await collection.createIndex(["_instance"], { name: INSTANCE_INDEX });

    await connection.InitializeSchema(LEGACY_SCHEMA_ID, definition);

    const keys = await indexKeysByName(LEGACY_SCHEMA_ID);
    expect(keys.email).to.deep.equal({ email: 1 });
    expect(keys[INSTANCE_INDEX]).to.deep.equal({ _instance: 1 });
    expect(keys[prefixedIndexName("email")]).to.deep.equal({
      _instance: 1,
      email: 1,
      _id: 1,
    });
  });

  it("keeps one physical index when two declared indexes share their fields", async () => {
    await dropPeopleCollection(SHARED_FIELDS_SCHEMA_ID);
    const sharedFields: SchemaDefinition = {
      [TABLE]: {
        fields: {},
        indexes: { email: {}, byMail: { fields: ["email"] } },
      },
    };

    await Promise.all(
      Array.from({ length: CONCURRENT_INITIALIZATIONS }, () =>
        connection.InitializeSchema(SHARED_FIELDS_SCHEMA_ID, sharedFields),
      ),
    );

    const keys = await indexKeysByName(SHARED_FIELDS_SCHEMA_ID);
    expect(keys).to.have.all.keys(
      PRIMARY_INDEX,
      INSTANCE_INDEX,
      prefixedIndexName("email"),
    );
  });
});

describe("instance-prefixed indexes: query plans", () => {
  before(async () => {
    schema = await indexedSchema();
  });

  afterEach(() => sinon.restore());

  it("serves a scoped getAll with the prefixed index", async () => {
    const query = schema
      .instance(TENANT)
      .table(TABLE)
      .getAll(`person-3@${TENANT}.test`, "email");

    expect(await usedIndexes(query)).to.deep.equal([
      prefixedIndexName("email"),
    ]);
  });

  it("serves a default-instance getAll with the prefixed index", async () => {
    const query = schema
      .instance()
      .table(TABLE)
      .getAll(`person-3@${DEFAULT_TENANT}.test`, "email");

    expect(await usedIndexes(query)).to.deep.equal([
      prefixedIndexName("email"),
    ]);
  });

  it("serves a scoped between with the prefixed index", async () => {
    const query = schema.instance(TENANT).table(TABLE).between("age", 5, 8);

    expect(await usedIndexes(query)).to.deep.equal([prefixedIndexName("age")]);
  });

  it("serves a scoped orderBy with the prefixed index", async () => {
    const query = schema.instance(TENANT).table(TABLE).orderBy("age");

    expect(await usedIndexes(query)).to.deep.equal([prefixedIndexName("age")]);
  });

  it("serves a default-instance orderBy with the prefixed index", async () => {
    const query = schema.instance().table(TABLE).orderBy("age");

    expect(await usedIndexes(query)).to.deep.equal([prefixedIndexName("age")]);
  });

  it("serves a scoped compound orderBy with the prefixed index", async () => {
    const query = schema.instance(TENANT).table(TABLE).orderBy("fullName");

    expect(await usedIndexes(query)).to.deep.equal([
      prefixedIndexName("fullName"),
    ]);
  });

  it("serves a scoped compound getAll with the prefixed index", async () => {
    const query = schema
      .instance(TENANT)
      .table(TABLE)
      .getAll(["last-1", "first-5"], "fullName");

    expect(await usedIndexes(query)).to.deep.equal([
      prefixedIndexName("fullName"),
    ]);
  });

  it("serves a scoped orderBy on a multi index with that index", async () => {
    const query = schema.instance(TENANT).table(TABLE).orderBy("skills");

    expect(await usedIndexes(query)).to.deep.equal([
      prefixedIndexName("skills"),
    ]);
  });

  it("serves a scoped orderBy on a unique index with that index", async () => {
    const query = schema.instance(TENANT).table(TABLE).orderBy("badge");

    expect(await usedIndexes(query)).to.deep.equal([
      instanceIndexName("badge"),
    ]);
  });

  it("serves a cross-instance orderBy on a unique index with the unprefixed index", async () => {
    const query = schema.instance(CROSS_INSTANCE).table(TABLE).orderBy("badge");

    expect(await usedIndexes(query)).to.deep.equal([
      tieBreakIndexName("badge"),
    ]);
  });

  it("reads the rows of a scoped orderBy no index serves through the instance index", async () => {
    const query = schema.instance(TENANT).table(TABLE).orderBy("firstName");

    expect(await usedIndexes(query)).to.have.members([
      BLOCKING_SORT,
      INSTANCE_INDEX,
    ]);
  });

  it("serves a cross-instance getAll with the unprefixed index", async () => {
    const query = schema
      .instance(CROSS_INSTANCE)
      .table(TABLE)
      .getAll("category-3", "category");

    expect(await usedIndexes(query)).to.deep.equal([
      tieBreakIndexName("category"),
    ]);
  });

  it("serves a cross-instance orderBy with the unprefixed index", async () => {
    const query = schema
      .instance(CROSS_INSTANCE)
      .table(TABLE)
      .orderBy("category");

    expect(await usedIndexes(query)).to.deep.equal([
      tieBreakIndexName("category"),
    ]);
  });
});

describe("instance-prefixed indexes: getAll on declared indexes", () => {
  before(async () => {
    schema = await indexedSchema();
  });

  afterEach(() => sinon.restore());

  it("matches on the fields of a renamed single-field index", async () => {
    const result = await schema
      .instance(TENANT)
      .table(TABLE)
      .getAll("nickname-7", "byNickname")
      .run();

    expect(sortedIds(result)).to.deep.equal([`${TENANT}-7`]);
  });

  it("reads a flat compound key as a single tuple", async () => {
    const result = await schema
      .instance(TENANT)
      .table(TABLE)
      .getAll(["last-1", "first-5"], "fullName")
      .run();

    expect(sortedIds(result)).to.deep.equal([`${TENANT}-5`]);
  });

  it("matches several tuples of a compound index", async () => {
    sinon.stub(Logging, "Warn");
    const result = await schema
      .instance(CROSS_INSTANCE)
      .table(TABLE)
      .getAll(
        [tupleKey("last-1", "first-5"), tupleKey("last-2", "first-6")],
        "fullName",
      )
      .run();

    expect(sortedIds(result)).to.deep.equal(
      [DEFAULT_TENANT, OTHER_TENANT, TENANT]
        .flatMap((tenant) => [`${tenant}-5`, `${tenant}-6`])
        .sort(),
    );
  });

  it("scopes a default-instance getAll to the default instance", async () => {
    const result = await schema
      .instance()
      .table(TABLE)
      .getAll("nickname-7", "byNickname")
      .run();

    expect(sortedIds(result)).to.deep.equal([`${DEFAULT_TENANT}-7`]);
  });

  it("rejects a compound key of the wrong arity", async () => {
    const query = schema
      .instance(TENANT)
      .table(TABLE)
      .getAll("last-1", "fullName");

    await assert.rejects(() => query.run(), /takes keys of 2 values/);
  });
});

describe("instance-prefixed indexes: schemas without a stored definition", () => {
  let unknown: Schema<PeopleTables>;

  before(async () => {
    unknown = await seedPeople(UNKNOWN_SCHEMA_ID, peopleDefinition());
    Schemas.unregister(UNKNOWN_SCHEMA_ID);
  });

  afterEach(() => sinon.restore());

  it("uses the index name as the field of getAll and between", async () => {
    const warn = sinon.stub(Logging, "Warn");
    const table = unknown.instance(CROSS_INSTANCE).table(TABLE);

    const byEmail = await table
      .getAll(`person-3@${TENANT}.test`, "email")
      .run();
    const byAge = await table.between("age", 5, 7).run();

    expect(sortedIds(byEmail)).to.deep.equal([`${TENANT}-3`]);
    expect(byAge).to.have.length(6);
    expect(warn.called).to.equal(false);
  });

  it("uses the index name as the field of a getAll mapped over an array", async () => {
    const people = unknown.instance(TENANT).table(TABLE);
    const nicknames = ValueProxy.constant<SelectionKey[]>([
      "nickname-2",
      "nickname-3",
    ]);
    const result = await people
      .get(`${TENANT}-1`)
      .do(() =>
        nicknames.map((nickname) => people.getAll(nickname, "nickname")),
      )
      .run();

    expect(result.map(sortedIds)).to.deep.equal([
      [`${TENANT}-2`],
      [`${TENANT}-3`],
    ]);
  });
});

describe("instance-prefixed indexes: cross-instance warnings", () => {
  let warningSchema: Schema<PeopleTables>;

  before(async () => {
    schema = await indexedSchema();
    warningSchema = await seedPeople(WARNING_SCHEMA_ID, peopleDefinition());
  });

  afterEach(() => sinon.restore());

  it("warns once per index named by a cross-instance query", async () => {
    const warn = sinon.stub(Logging, "Warn");
    const table = warningSchema.instance(CROSS_INSTANCE).table(TABLE);

    await table.getAll(`person-1@${TENANT}.test`, "email").run();
    await table.getAll(`person-2@${TENANT}.test`, "email").run();
    await table.between("age", 1, 3).run();
    await table.orderBy("age").run();

    const messages = warn.getCalls().map((call) => String(call.args[0]));
    expect(messages).to.have.length(2);
    expect(messages[0]).to.include('"email"');
    expect(messages[1]).to.include('"age"');
  });

  it("does not warn for crossInstance indexes, scoped queries or filters", async () => {
    const warn = sinon.stub(Logging, "Warn");

    await schema
      .instance(CROSS_INSTANCE)
      .table(TABLE)
      .getAll("category-1", "category")
      .run();
    await schema
      .instance(TENANT)
      .table(TABLE)
      .getAll("nickname-1", "byNickname")
      .run();
    await schema
      .instance(CROSS_INSTANCE)
      .table(TABLE)
      .filter((row) => row.key("firstName").eq("first-1"))
      .run();

    expect(warn.called).to.equal(false);
  });
});
