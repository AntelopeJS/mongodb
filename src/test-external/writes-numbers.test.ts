import { expect } from "chai";
import { BSON, type Document, type MongoClient, ObjectId } from "mongodb";
import type { Schema } from "@antelopejs/interface-database/schema";

import { type ErpTables, RegisterErp } from "./erp";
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

/** The message of the error `work` rejects with, or the answer it gave instead. */
function Refusal(work: PromiseLike<unknown>): PromiseLike<string> {
  return work.then(
    (answer) => `answered ${JSON.stringify(answer)}`,
    (error: unknown) => String(error),
  );
}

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

    const error = await Refusal(
      Table("customers")
        .insert({ email: "past@example.com", points: "9223372036854775808" })
        .run(),
    );
    expect(error).to.contain("'points'");
  });

  it("refuses a decimal text no Decimal128 holds, naming its field", async () => {
    for (const total of ["1".repeat(40), "1E+7000"]) {
      const error = await Refusal(
        Table("orders").insert({ status: "draft", total }).run(),
      );
      expect(error).to.contain("'total'");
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

    const error = await Refusal(
      Table("invoices").insert({ _id: key, orderRef: "mine" }).run(),
    );
    expect(error).to.contain("'_id'");
  });
});
