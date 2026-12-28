import { expect } from "chai";
import { type Collection, type MongoClient, ObjectId } from "mongodb";
import { Schema } from "@antelopejs/interface-database/schema";

import { AdminClient, CLIENT_DATABASE } from "./fixture";

interface Tables {
  orders: { _id: string; note: string; orderedAt: Date | string };
}

const DATED_NOTES = 200;
const STORED = new Date("2025-06-01T08:00:00Z");

const DATE_TEXTS = [
  ["2024-01-02", "2024-01-02T00:00:00.000Z"],
  ["2024-01-02T10:00:00.5+02:00", "2024-01-02T08:00:00.500Z"],
  ["+012024-01-02T00:00:00.000Z", "+012024-01-02T00:00:00.000Z"],
];

const OTHER_TEXTS = ["Order 5", "5", "2024-02-31", "2024-13-01", ""];

describe("dates in an external write", () => {
  const ids = Array.from({ length: DATED_NOTES }, () => new ObjectId());
  const target = ids[0].toHexString();
  let admin: MongoClient;
  let schema: Schema<Tables>;

  function Stored(): Collection {
    return admin.db(CLIENT_DATABASE).collection("orders");
  }

  function Orders() {
    return schema.instance().table("orders");
  }

  before(async () => {
    admin = await AdminClient();
    schema = new Schema<Tables>("external_dates", {
      orders: {
        fields: { _id: "string", note: "string", orderedAt: "date" },
        indexes: {},
      },
    });
    await Stored().insertMany(
      ids.map((_id) => ({ _id, note: STORED, orderedAt: STORED })),
    );
    await schema.waitForIndexes().run();
  });

  after(async () => {
    await Stored().deleteMany({ _id: { $in: ids } });
    await admin.close();
  });

  for (const [text, expected] of DATE_TEXTS) {
    it(`stores the ISO text ${text} in a date field as that date`, async () => {
      await Orders().get(target).update({ orderedAt: text }).run();
      const row = await Orders().get(target).run();
      expect(row.orderedAt).to.deep.equal(new Date(expected));
    });
  }

  for (const text of OTHER_TEXTS) {
    it(`refuses the text "${text}" in a date field, and names it`, async () => {
      const writes = [
        () => Orders().insert({ orderedAt: text }).run(),
        () => Orders().get(target).update({ orderedAt: text }).run(),
      ];
      const count = await Stored().countDocuments();
      for (const write of writes) {
        const refusal = await write().then(
          () => undefined,
          (error: unknown) => error,
        );
        expect(refusal).to.deep.include({
          kind: "invalid",
          fields: ["orderedAt"],
        });
      }
      expect(await Stored().countDocuments()).to.equal(count);
    });
  }

  for (const text of ["Order 5", "2024-01-02"]) {
    it(`stores "${text}" as text over a date that a string field cannot read`, async () => {
      const [, id] = ids;
      await Stored().updateOne({ _id: id }, { $set: { note: STORED } });
      await Orders().get(id.toHexString()).update({ note: text }).run();
      const row = await Orders().get(id.toHexString()).run();
      expect(row.note).to.equal(text);
    });
  }
});
