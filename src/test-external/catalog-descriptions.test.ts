import { expect } from "chai";
import {
  type ColumnDescription,
  DescribeRelations,
  ListRelations,
  Profile,
  type RelationDescription,
} from "@antelopejs/interface-database-catalog";
import {
  Binary,
  type CreateCollectionOptions,
  type Db,
  type Document,
  type MongoClient,
  UUID,
} from "mongodb";

import { AdminClient, CLIENT_DATABASE, WRITER_USER } from "./fixture";

const COLLECTION = "catalog_descriptions";
const RELATION = `${CLIENT_DATABASE}.${COLLECTION}`;
const LOCKED = "locked_out";
const PARTIAL_ROLE = "partial_reader";

let admin: MongoClient;
let db: Db;

/** Describes a collection that holds `documents`, dropped once the test ends. */
async function describeRows(
  documents: Document[],
  properties?: Document,
): Promise<RelationDescription> {
  const options: CreateCollectionOptions = properties
    ? {
        validator: { $jsonSchema: properties },
        validationAction: "warn",
      }
    : {};
  const collection = await db.createCollection<Document>(COLLECTION, options);
  await collection.insertMany(documents);
  const [description] = await DescribeRelations([RELATION]);
  return description;
}

function columnOf(
  description: RelationDescription,
  name: string,
): ColumnDescription | undefined {
  return description.columns.find((column) => column.name === name);
}

async function refusalOf<T>(work: PromiseLike<T>): Promise<string> {
  return Promise.resolve(work).then(
    () => "answered",
    (error: unknown) => String(error),
  );
}

describe("a field an external MongoDB catalog describes", () => {
  before(async () => {
    admin = await AdminClient();
    db = admin.db(CLIENT_DATABASE);
  });

  afterEach(() => db.collection(COLLECTION).drop());

  after(() => admin.close());

  it("is nullable when a document holds null for it or lacks it, though the validator requires it", async () => {
    const described = await describeRows(
      [
        { closedAt: null, state: "a", kind: "x" },
        { closedAt: new Date(0), kind: "y" },
      ],
      { required: ["closedAt", "state", "kind"] },
    );
    const nullable = ["closedAt", "state", "kind"].map(
      (name) => columnOf(described, name)?.nullable,
    );
    expect(nullable).to.deep.equal([true, true, false]);
  });

  it("has the type its validator gives when the sample holds only null for it", async () => {
    const described = await describeRows([{ closedAt: null, note: null }], {
      properties: { closedAt: { bsonType: ["date", "null"] } },
    });
    const closedAt = columnOf(described, "closedAt");
    expect(closedAt?.accepts).to.deep.equal([{ declared: "date" }]);
    expect(closedAt?.nullable).to.equal(true);
    const note = columnOf(described, "note");
    expect(note).to.include({
      native: "null",
      unsupported: "the sample holds only null for it",
    });
  });

  it("has no null among the labels of its enum", async () => {
    const described = await describeRows([{ state: "draft" }], {
      properties: { state: { enum: ["draft", null, 3] } },
    });
    expect(columnOf(described, "state")?.enumLabels).to.deep.equal([
      "draft",
      "3",
    ]);
  });

  it("is never read-only when it is an object _id, which an insert gives", async () => {
    const [lines] = await DescribeRelations([`${CLIENT_DATABASE}.order_lines`]);
    const id = columnOf(lines, "_id");
    expect(id?.accepts).to.deep.equal([{ declared: "string" }]);
    expect(id).to.not.have.property("readOnly");
    const described = await describeRows([{ address: { city: "Lyon" } }]);
    expect(columnOf(described, "address")?.readOnly).to.be.a("string");
  });

  it("has no declaration under a name registration refuses, and no profile", async () => {
    const described = await describeRows([{ "a.b": "x", kind: "y" }]);
    await db.collection(COLLECTION).updateMany({}, [
      {
        $replaceWith: {
          $setField: {
            field: { $literal: "$price" },
            input: "$$ROOT",
            value: 3,
          },
        },
      },
    ]);
    const [again] = await DescribeRelations([RELATION]);
    for (const column of [
      columnOf(described, "a.b"),
      columnOf(again, "$price"),
    ]) {
      expect(column?.accepts).to.deep.equal([]);
      expect(column?.unsupported).to.contain("a dot or a leading $");
    }
    const profile = await Profile({ relation: RELATION });
    expect(profile.columns.map((column) => column.name)).to.deep.equal([
      "_id",
      "kind",
    ]);
  });

  it("reads as number[] when its elements mix number types", async () => {
    const described = await describeRows([{ scores: [1, 2.5, null] }]);
    const scores = columnOf(described, "scores");
    expect(scores?.accepts).to.deep.equal([{ declared: "number[]" }]);
    expect(scores).to.not.have.property("unsupported");
  });

  it("says why an array has no declaration", async () => {
    const described = await describeRows([
      { none: [], mixed: [1, "a", "b", "c"], nested: [[1]] },
    ]);
    const reasons = ["none", "mixed", "nested"].map((name) => {
      const column = columnOf(described, name);
      return [column?.accepts, column?.unsupported];
    });
    expect(reasons).to.deep.equal([
      [[], "the sample holds no element of it"],
      [[], "its elements read as no one declaration: string 75% | int 25%"],
      [[], "elements of type array are not supported"],
    ]);
  });

  it("describes UUID and generic binary fields distinctly and keeps document field order with _id first", async () => {
    const described = await describeRows([
      {
        _id: 1,
        token: new UUID("0b7c6d1e-0000-4000-8000-000000000001"),
        raw: new Binary(Buffer.from([1, 2]), Binary.SUBTYPE_DEFAULT),
        label: "a",
      },
    ]);
    expect(described.columns.map((column) => column.name)).to.deep.equal([
      "_id",
      "token",
      "raw",
      "label",
    ]);
    const token = columnOf(described, "token");
    expect(token?.native).to.equal("uuid 100%");
    expect(token?.accepts).to.deep.equal([{ declared: "string" }]);
    const raw = columnOf(described, "raw");
    expect(raw?.native).to.equal("binData 100%");
    expect(raw?.accepts).to.deep.equal([]);
  });
});

describe("the indexes an external MongoDB catalog describes", () => {
  before(async () => {
    admin = await AdminClient();
    db = admin.db(CLIENT_DATABASE);
  });

  after(async () => {
    await db.collection(COLLECTION).drop();
    await admin.close();
  });

  it("names the fields of a text index, and says _id is unique", async () => {
    const collection = await db.createCollection(COLLECTION);
    await collection.insertOne({ title: "a" });
    await collection.createIndex(
      { shop: 1, title: "text", body: "text", at: 1 },
      { name: "search" },
    );
    const [described] = await DescribeRelations([RELATION]);
    expect(described.indexes).to.deep.equal([
      { name: "_id_", columns: ["_id"], unique: true },
      {
        name: "search",
        columns: ["shop", "body", "title", "at"],
        unique: false,
      },
    ]);
  });
});

describe("what an external MongoDB catalog cannot read", () => {
  before(async () => {
    admin = await AdminClient();
    db = admin.db(CLIENT_DATABASE);
  });

  after(() => admin.close());

  it("lists a collection the account cannot read, beside the others, and says it cannot be registered", async () => {
    const listed = await db.listCollections({}, { nameOnly: true }).toArray();
    await db.collection(LOCKED).insertOne({ a: 1 });
    const info = await db.command({ usersInfo: WRITER_USER });
    const roles: unknown = info.users[0].roles;
    await db.command({
      createRole: PARTIAL_ROLE,
      privileges: [
        {
          resource: { db: CLIENT_DATABASE, collection: "" },
          actions: ["listCollections"],
        },
        ...listed.map(({ name }) => ({
          resource: { db: CLIENT_DATABASE, collection: name },
          actions: ["find", "listIndexes", "collStats"],
        })),
      ],
      roles: [],
    });
    try {
      await db.command({ updateUser: WRITER_USER, roles: [PARTIAL_ROLE] });
      const relations = await ListRelations();
      const locked = relations.find((relation) => relation.name === LOCKED);
      expect(locked).to.deep.include({ key: null, estimatedRows: null });
      expect(locked?.unmappable).to.contain("cannot read");
      const orders = relations.find((relation) => relation.name === "orders");
      expect(orders?.key?.columns).to.deep.equal(["_id"]);
      expect(orders).to.not.have.property("unmappable");
    } finally {
      await db.command({ updateUser: WRITER_USER, roles });
      await db.command({ dropRole: PARTIAL_ROLE });
      await db.collection(LOCKED).drop();
    }
  });

  it("refuses to describe a collection whose sample does not finish, rather than call its fields null", async () => {
    const expire = (mode: string) =>
      admin
        .db("admin")
        .command({ configureFailPoint: "maxTimeAlwaysTimeOut", mode });
    const relation = `${CLIENT_DATABASE}.orders`;
    await expire("alwaysOn");
    try {
      const refusal = `The sample of '${relation}' did not finish: timeout`;
      expect(await refusalOf(DescribeRelations([relation]))).to.contain(
        refusal,
      );
      expect(
        await refusalOf(Profile({ relation, columns: ["status"] })),
      ).to.contain(refusal);
    } finally {
      await expire("off");
    }
    const [orders] = await DescribeRelations([relation]);
    expect(orders.columns.length).to.be.greaterThan(1);
  });
});
