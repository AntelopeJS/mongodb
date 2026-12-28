import { expect } from "chai";
import {
  CheckReference,
  type ColumnProfile,
  Profile,
  type ReferenceMatch,
  SampleRows,
} from "@antelopejs/interface-database-catalog";
import {
  Binary,
  type Db,
  type Document,
  Decimal128,
  type MongoClient,
  ObjectId,
  UUID,
} from "mongodb";

import { ValueOf } from "../implementations/catalog/measures";
import { AdminClient, CLIENT_DATABASE } from "./fixture";

const COLLECTION = "catalog_profiles";
const PARENTS = "catalog_profile_parents";
const RELATION = `${CLIENT_DATABASE}.${COLLECTION}`;
/** Milliseconds of a date the server stores and a JavaScript `Date` cannot hold. */
const FAR_DATE = "9000000000000000";

let admin: MongoClient;
let db: Db;

function repeated(rows: number, document: Document): Document[] {
  return Array.from({ length: rows }, () => ({ ...document }));
}

async function store(documents: Document[]): Promise<void> {
  await db.collection<Document>(COLLECTION).insertMany(documents);
}

async function profileOf(
  column: string,
  collection = COLLECTION,
): Promise<ColumnProfile> {
  const profile = await Profile({
    relation: `${CLIENT_DATABASE}.${collection}`,
    columns: [column],
  });
  return profile.columns[0];
}

async function matchOf(
  children: Document[],
  parents: Document[],
): Promise<ReferenceMatch | undefined> {
  await store(children);
  await db.collection<Document>(PARENTS).insertMany(parents);
  return ValueOf(
    await CheckReference({
      from: { relation: RELATION, column: "ref" },
      to: { relation: `${CLIENT_DATABASE}.${PARENTS}`, column: "_id" },
    }),
  );
}

function useCollections() {
  before(async () => {
    admin = await AdminClient();
    db = admin.db(CLIENT_DATABASE);
  });

  afterEach(async () => {
    await db.collection(COLLECTION).drop();
    await db.collection(PARENTS).drop();
  });

  after(() => admin.close());
}

describe("the profile of an external MongoDB collection", () => {
  useCollections();

  it("counts the keys of a number, object or date _id, and calls them identifiers", async () => {
    for (const collection of ["invoices", "order_lines"]) {
      const id = await profileOf("_id", collection);
      expect(ValueOf(id.distinct), collection).to.equal(
        collection === "invoices" ? 300 : 200,
      );
      expect(id.traits, collection).to.deep.equal(["identifier-like"]);
    }
    const days = Array.from({ length: 120 }, (_, day) => ({
      _id: new Date(Date.UTC(2024, 0, day + 1)),
    }));
    await store(days);
    const id = await profileOf("_id");
    expect(ValueOf(id.distinct)).to.equal(120);
    expect(id.traits).to.deep.equal(["identifier-like", "time-axis"]);
  });

  it("keeps the measures of a date field beside a date JavaScript cannot hold", async () => {
    await store([
      { at: new Date("2024-01-05T00:00:00Z") },
      { at: new Date("2024-02-05T00:00:00Z") },
      { at: null, late: true },
    ]);
    const far = { $toDate: { $toLong: FAR_DATE } };
    await db
      .collection(COLLECTION)
      .updateOne({ late: true }, [{ $set: { at: far, inner: { at: far } } }]);
    const at = await profileOf("at");
    expect(ValueOf(at.range)).to.deep.equal({
      min: "2024-01-05T00:00:00.000Z",
      max: "2024-02-05T00:00:00.000Z",
    });
    expect(ValueOf(at.months)).to.deep.equal([
      { month: "2024-01", rows: 1 },
      { month: "2024-02", rows: 1 },
    ]);
    expect(ValueOf(at.distinct)).to.equal(3);
    const sample = await SampleRows({
      relation: RELATION,
      columns: ["at"],
      limit: 3,
    });
    expect(sample.rows.map(([value]) => value)).to.deep.equal([
      { text: "2024-01-05T00:00:00.000Z", truncated: false },
      { text: "2024-02-05T00:00:00.000Z", truncated: false },
      { text: "Invalid Date", truncated: false },
    ]);
  });

  it("ends the range of a number field at a number, never at NaN", async () => {
    await store([
      ...repeated(5, { v: Number.NaN }),
      ...repeated(5, { v: Decimal128.fromString("NaN") }),
      ...repeated(5, { v: 1 }),
      ...repeated(5, { v: 9 }),
    ]);
    expect(ValueOf((await profileOf("v")).range)).to.deep.equal({
      min: 1,
      max: 9,
    });
  });

  it("names no binary value as a category, and counts its rows in other", async () => {
    await store([
      ...repeated(90, { code: "A" }),
      ...repeated(6, { code: new Binary(Buffer.from([1, 2])) }),
      ...repeated(5, {
        code: new UUID("0b7c6d1e-0000-4000-8000-000000000001"),
      }),
      ...repeated(2, { code: "B" }),
    ]);
    expect(ValueOf((await profileOf("code")).categories)).to.deep.equal({
      values: [{ value: "A", rows: 90 }],
      other: 13,
    });
  });

  it("calls no field enum-like when it holds no value", async () => {
    await db.createCollection(COLLECTION, {
      validator: {
        $jsonSchema: { properties: { nickname: { bsonType: "string" } } },
      },
    });
    await store([
      ...repeated(100, { kind: "x" }),
      ...repeated(1, { kind: "y" }),
    ]);
    expect((await profileOf("nickname")).traits).to.deep.equal([]);
    expect((await profileOf("kind")).traits).to.deep.equal(["enum-like"]);
  });

  it("says the rows of a view it counted are exact", async () => {
    const profile = await Profile({
      relation: `${CLIENT_DATABASE}.big_customers`,
      columns: ["name"],
    });
    expect(ValueOf(profile.rows)).to.deep.equal({ rows: 500, exact: true });
  });
});

describe("a reference an external MongoDB catalog checks", () => {
  useCollections();

  it("finds an ObjectId or a UUID that a child spells in upper case", async () => {
    const id = "abcdefabcdefabcdefabcdef";
    const match = await matchOf(
      [
        { ref: id.toUpperCase() },
        { ref: id },
        { ref: "ffffffffffffffffffffffff" },
        { ref: "FFFFFFFFFFFFFFFFFFFFFFFE" },
      ],
      [{ _id: new ObjectId(id) }],
    );
    expect(match).to.include({ containment: 0.5, checkedRows: 4 });
    await db.collection(COLLECTION).drop();
    await db.collection(PARENTS).drop();
    const uuid = "0b7c6d1e-0000-4000-8000-00000000000a";
    const uuids = await matchOf(
      [{ ref: uuid.toUpperCase() }],
      [{ _id: new UUID(uuid) }],
    );
    expect(uuids?.containment).to.equal(1);
  });

  it("does not find an upper-case text whose lower-case form alone is stored as text", async () => {
    const text = "abcdefabcdefabcdefabcdef";
    const match = await matchOf(
      [{ ref: text.toUpperCase() }, { ref: text }],
      [{ _id: text }, { _id: "other" }],
    );
    expect(match?.containment).to.equal(0.5);
  });
});
