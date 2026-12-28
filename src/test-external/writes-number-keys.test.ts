import { expect } from "chai";
import { Decimal128, type MongoClient } from "mongodb";
import { Schema } from "@antelopejs/interface-database/schema";

import { AdminClient, CLIENT_DATABASE } from "./fixture";

const PARCELS = "parcels";

interface Tables {
  parcels: { _id: string; label: string };
}

const STORED = {
  "a Decimal128 with trailing zeros": Decimal128.fromString("11.10"),
  "a Decimal128 of 34 digits": Decimal128.fromString(
    "1234567890.123456789012345678901234",
  ),
  "a Decimal128 past 64 bits": Decimal128.fromString("99999999999999999999999"),
  "a small double": 0.00001,
  "a large double": 1e21,
  "a double of 17 digits": 0.1 + 0.2,
  "an infinite double": Number.POSITIVE_INFINITY,
};

describe("a number key of an external collection", () => {
  let admin: MongoClient;
  let schema: Schema<Tables>;

  function Stored() {
    return admin
      .db(CLIENT_DATABASE)
      .collection<{ _id: Decimal128 | number; label: string }>(PARCELS);
  }

  function Parcels() {
    return schema.instance().table(PARCELS);
  }

  async function KeyOf(label: string): Promise<string> {
    const rows = await Parcels().run();
    const row = rows.find((candidate) => candidate.label === label);
    return String(row?._id);
  }

  before(async () => {
    admin = await AdminClient();
    await Stored().insertOne({ _id: 7, label: "an integer" });
    schema = new Schema<Tables>("external_number_keys", {
      [PARCELS]: { fields: { _id: "string", label: "string" }, indexes: {} },
    });
    await schema.waitForIndexes().run();
  });

  beforeEach(async () => {
    await Stored().deleteMany({});
    await Stored().insertMany(
      Object.entries(STORED).map(([label, _id]) => ({ _id, label })),
    );
  });

  after(async () => {
    await Stored().drop();
    await admin.close();
  });

  it("deletes only the row a filter selects of two whose keys read as one text", async () => {
    await Stored().insertMany([
      { _id: 2.7, label: "keep" },
      { _id: Decimal128.fromString("2.7"), label: "drop" },
    ]);
    const deleted = await Parcels()
      .filter((row) => row.key("label").match("^drop$"))
      .delete()
      .run();
    expect(deleted).to.equal(1);
    const left = await Stored()
      .find({ label: /^(keep|drop)$/ })
      .toArray();
    expect(left).to.deep.equal([{ _id: 2.7, label: "keep" }]);
  });

  for (const label of Object.keys(STORED)) {
    it(`finds ${label} by the text it reads as`, async () => {
      const key = await KeyOf(label);
      const found = [
        await Parcels().get(key).run(),
        ...(await Parcels().getAll([key]).run()),
        ...(await Parcels()
          .filter((row) => row.key("_id").eq(key))
          .run()),
      ];
      expect(found).to.deep.equal(Array(3).fill({ _id: key, label }));
    });

    it(`writes ${label} read whole, then deletes it behind a filter`, async () => {
      const _id = await KeyOf(label);
      const written = { _id, label: `${label}, moved` };
      expect(await Parcels().get(_id).update(written).run()).to.equal(1);
      const deleted = await Parcels()
        .filter((row) => row.key("label").match("moved$"))
        .delete()
        .run();
      expect(deleted).to.equal(1);
      expect(await Stored().countDocuments({ label: /moved$/ })).to.equal(0);
    });
  }
});
