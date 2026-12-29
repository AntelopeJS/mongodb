import { expect } from "chai";
import { BSON, type Document, type MongoClient, ObjectId, UUID } from "mongodb";
import type { Schema } from "@antelopejs/interface-database/schema";

import { type ErpTables, Refusal, RegisterErp } from "./erp";
import { AdminClient, CLIENT_DATABASE } from "./fixture";

let erp: Schema<ErpTables>;
let admin: MongoClient;

function Table(name: string) {
  return erp.instance().table(name);
}

function Stored(collection: string, id: string): Promise<Document | null> {
  return admin
    .db(CLIENT_DATABASE)
    .collection(collection)
    .findOne({ _id: new ObjectId(id) });
}

type SeedId = ObjectId | string | BSON.Long | UUID | Document | Date;

const KEY_CASES: {
  name: string;
  seedId: SeedId;
  insert: Document;
  expected?: string;
}[] = [
  {
    name: "objectId",
    seedId: new ObjectId("65f000030000000000000001"),
    insert: { label: "generated-oid" },
  },
  {
    name: "string",
    seedId: "seed-str",
    insert: { _id: "new-str", label: "str" },
    expected: "new-str",
  },
  {
    name: "long",
    seedId: BSON.Long.fromString("9007199254740993"),
    insert: { _id: "9007199254740995", label: "long" },
    expected: "9007199254740995",
  },
  {
    name: "uuid",
    seedId: new UUID("0b7c6d1e-0000-4000-8000-000000000010"),
    insert: { label: "generated-uuid" },
  },
  {
    name: "object",
    seedId: { b: 1, a: "x" },
    insert: { _id: '{"b":2,"a":"y"}', label: "obj" },
    expected: '{"b":{"$numberInt":"2"},"a":"y"}',
  },
  {
    name: "date",
    seedId: new Date("2025-01-01T00:00:00.000Z"),
    insert: { _id: "2025-06-15T12:30:00.000Z", label: "date" },
    expected: "2025-06-15T12:30:00.000Z",
  },
];

describe("the numbers and the keys an external insert takes", () => {
  before(async () => {
    erp = await RegisterErp();
    admin = await AdminClient();
  });

  after(async () => {
    await admin.close();
  });

  it("stores each finite number and decimal text in a Decimal128 field as its exact value", async () => {
    const cases: [number | string, string][] = [
      [1e-7, "1E-7"],
      [1e21, "1E+21"],
      ["1E-7", "1E-7"],
      [
        "1234567890.123456789012345678901234",
        "1234567890.123456789012345678901234",
      ],
    ];
    for (const [total, expected] of cases) {
      const [id] = await Table("orders")
        .insert({ status: "draft", total })
        .run();
      const stored = await Stored("orders", id);
      await admin
        .db(CLIENT_DATABASE)
        .collection("orders")
        .deleteOne({ _id: new ObjectId(id) });
      expect(String(stored?.total), String(total)).to.equal(expected);
    }
  });

  it("stores the text of the largest Long, and refuses the next integer", async () => {
    const [id] = await Table("customers")
      .insert({ email: "largest@example.com", points: "9223372036854775807" })
      .run();
    const stored = await Stored("customers", id);
    await Table("customers").get(id).delete().run();
    expect(BSON.EJSON.stringify(stored?.points, { relaxed: false })).to.equal(
      '{"$numberLong":"9223372036854775807"}',
    );

    const error = await Refusal(() =>
      Table("customers")
        .insert({ email: "past@example.com", points: "9223372036854775808" })
        .run(),
    );
    expect(error.message).to.contain("'points'");
  });

  it("refuses a decimal text no Decimal128 holds, naming its field", async () => {
    for (const total of ["1".repeat(40), "1E+7000"]) {
      const error = await Refusal(() =>
        Table("orders").insert({ status: "draft", total }).run(),
      );
      expect(error.message).to.contain("'total'");
    }
  });

  it("addresses no document by a number key past 64 bits", async () => {
    const key = "99999999999999999999";
    const wrapped = BSON.Long.fromString("7766279631452241919");
    const invoices = admin
      .db(CLIENT_DATABASE)
      .collection<{ _id: BSON.Long; orderRef: string }>("invoices");
    await invoices.insertOne({ _id: wrapped, orderRef: "other" });
    const row = await Table("invoices").get(key).run();
    await invoices.deleteOne({ _id: wrapped });
    expect(row ?? null).to.equal(null);

    const error = await Refusal(() =>
      Table("invoices").insert({ _id: key, orderRef: "mine" }).run(),
    );
    expect(error.message).to.contain("'_id'");
  });

  it("renders keys matching reads when inserting across every key type class", async () => {
    const db = admin.db(CLIENT_DATABASE);
    for (const item of KEY_CASES) {
      await db
        .collection("parcels")
        .drop()
        .catch(() => undefined);
      await db
        .collection<{ _id: SeedId; label: string }>("parcels")
        .insertOne({ _id: item.seedId, label: "seed" });
      try {
        const schema = await RegisterErp(
          {
            parcels: {
              fields: { _id: "string", label: "string" },
              indexes: {},
            },
          },
          `parcels_${item.name}`,
        );
        const parcels = schema.instance().table("parcels");
        const [returned] = await parcels.insert(item.insert).run();
        if (item.expected !== undefined) {
          expect(returned, item.name).to.equal(item.expected);
        }
        const readBack = await parcels.get(returned).run();
        expect(readBack?._id, item.name).to.equal(returned);
      } finally {
        await db
          .collection("parcels")
          .drop()
          .catch(() => undefined);
      }
    }
  });
});
