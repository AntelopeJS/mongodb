import { expect } from "chai";
import type { Document, MongoClient } from "mongodb";
import { Schema } from "@antelopejs/interface-database/schema";

import { RegisterErp } from "./erp";
import { AdminClient, CLIENT_DATABASE, CustomerId, OrderId } from "./fixture";

const CLUSTERED = "clustered_notes";
const NESTED_KEYS = "nested_keys";
const TAGGED = "tagged_notes";

interface Tables {
  customers: { _id: string; name: string };
  invoices: { _id: string; orderRef: string; note: string };
  orders: { _id: string; customerId: string };
}

let erp: Schema<Tables>;
let admin: MongoClient;

async function Fill(name: string, documents: Document[], options?: Document) {
  const db = admin.db(CLIENT_DATABASE);
  const collection = await db.createCollection(name, options);
  await collection.insertMany(documents);
}

describe("an external read by key behind a filter that converts the rows", () => {
  const keys = [1, 2, 10].map((index) => CustomerId(index).toHexString());

  function Named() {
    return erp
      .instance()
      .table("customers")
      .filter((row) => row.key("name").match("^Customer (1|10)$"));
  }

  function Billed() {
    return erp
      .instance()
      .table("invoices")
      .filter((row) => row.key("orderRef").match("^65f0"));
  }

  before(async () => {
    erp = new Schema<Tables>("external_filtered_keys", {
      customers: {
        fields: { _id: "string", name: "string" },
        indexes: {},
      },
      invoices: {
        fields: { _id: "string", orderRef: "string", note: "string" },
        indexes: {},
      },
      orders: { fields: { _id: "string", customerId: "string" }, indexes: {} },
    });
    admin = await AdminClient();
  });

  after(() => admin.close());

  it("gets the row whose key it is, when the filter keeps it", async () => {
    const row = await Named().get(keys[0]).run();
    expect(row).to.deep.include({ _id: keys[0], name: "Customer 1" });
    expect(await Named().get(keys[1]).run()).to.equal(undefined);
    expect(await Named().get("nope").run()).to.equal(undefined);
  });

  it("gets the rows of a list and of a range of keys", async () => {
    const listed = await Named().getAll(keys, "_id").run();
    const between = await Named().between("_id", keys[0], keys[2]).run();
    expect(listed.map((row) => row._id)).to.have.members([keys[0], keys[2]]);
    expect(between.map((row) => row._id)).to.deep.equal([keys[0]]);
  });

  it("gets a row by a key computed on the server", async () => {
    const names = await erp
      .instance()
      .table("orders")
      .getAll([OrderId(1).toHexString()], "_id")
      .map((order) =>
        erp
          .instance()
          .table("customers")
          .filter((row) => row.key("name").match("^Customer 7$"))
          .get(order.key("customerId"))
          .key("name"),
      )
      .run();
    expect(names).to.deep.equal(["Customer 7"]);
  });

  for (const direction of ["asc", "desc"] as const) {
    it(`sorts number keys as numbers, ${direction}`, async () => {
      const numbers = [99_999, 100_000, 100_001];
      const expected = direction === "asc" ? numbers : [...numbers].reverse();
      const invoices = admin
        .db(CLIENT_DATABASE)
        .collection<{ _id: number; orderRef: string }>("invoices");
      await invoices.insertOne({ _id: 99_999, orderRef: "65f0" });
      const rows = await Billed()
        .orderBy("_id", direction)
        .filter((row) => row.key("_id").match("^(99999|100000|100001)$"))
        .run();
      const tied = await Billed()
        .filter((row) => row.key("_id").match("^(99999|100000|100001)$"))
        .orderBy("_id", direction)
        .orderBy("note", direction)
        .run();
      await invoices.deleteOne({ _id: 99_999 });
      expect(rows.map((row) => row._id)).to.deep.equal(expected.map(String));
      expect(tied.map((row) => row._id)).to.deep.equal(expected.map(String));
    });
  }
});

describe("the documents an external collection stores", () => {
  before(async () => {
    admin = await AdminClient();
    await Fill(CLUSTERED, [{ _id: "a", text: "first" }], {
      clusteredIndex: { key: { _id: 1 }, unique: true, name: "by key" },
    });
    await Fill(NESTED_KEYS, [
      {
        _id: new Map([
          [
            "a",
            new Map([
              ["b", 1],
              ["2", 1],
            ]),
          ],
        ]),
        text: "first",
      },
    ]);
    await Fill(TAGGED, [{ _id: "a", tag: { _id: { group: 1 }, name: "red" } }]);
  });

  after(async () => {
    const db = admin.db(CLIENT_DATABASE);
    await Promise.all(
      [CLUSTERED, NESTED_KEYS, TAGGED].map((name) =>
        db.collection(name).drop(),
      ),
    );
    await admin.close();
  });

  it("reads a clustered collection whose index has a name of its own", async () => {
    const schema = new Schema<{ [CLUSTERED]: { _id: string; text: string } }>(
      "external_clustered",
      {
        [CLUSTERED]: { fields: { _id: "string", text: "string" }, indexes: {} },
      },
    );
    const notes = schema.instance().table(CLUSTERED);
    expect(await notes.get("a").run()).to.deep.equal({
      _id: "a",
      text: "first",
    });
  });

  it("answers no key for objects whose nested subfields JavaScript reorders", async () => {
    const schema = new Schema<{ [NESTED_KEYS]: { text: string } }>(
      "external_nested_keys",
      { [NESTED_KEYS]: { fields: { text: "string" }, indexes: {} } },
    );
    const rows = await schema.instance().table(NESTED_KEYS).run();
    expect(rows).to.deep.equal([{ text: "first" }]);
  });

  it("answers the object key of a row that a map reads from another collection as text", async () => {
    const tables = await RegisterErp();
    const [line] = await tables
      .instance()
      .table("products")
      .getAll(["SKU-00001"], "_id")
      .map((product) =>
        tables
          .instance()
          .table("order_lines")
          .filter((row) => row.key("sku").eq(product.key("_id")))
          .nth(0),
      )
      .run();
    const key = `{"order":{"$oid":"${OrderId(1).toHexString()}"},"line":{"$numberInt":"1"}}`;
    expect(line).to.deep.include({ _id: key });
  });

  it("answers the _id inside an object field as the object it is", async () => {
    const schema = new Schema<{ [TAGGED]: { _id: string; tag: object } }>(
      "external_tagged",
      { [TAGGED]: { fields: { _id: "string", tag: "object" }, indexes: {} } },
    );
    const rows = await schema.instance().table(TAGGED).run();
    expect(rows).to.deep.equal([
      { _id: "a", tag: { _id: { group: 1 }, name: "red" } },
    ]);
  });
});
