import { expect } from "chai";
import { type Collection, Long, type MongoClient, ObjectId } from "mongodb";
import { Schema } from "@antelopejs/interface-database/schema";

import { AdminClient, CLIENT_DATABASE, CustomerId } from "./fixture";

interface Tables {
  customers: { _id: string; name: string; points: string | number };
}

const CUSTOMER = CustomerId(17);

describe("a fraction in an external write", () => {
  let admin: MongoClient;
  let schema: Schema<Tables>;

  function Stored(): Collection {
    return admin.db(CLIENT_DATABASE).collection("customers");
  }

  function Customers() {
    return schema.instance().table("customers");
  }

  before(async () => {
    admin = await AdminClient();
    schema = new Schema<Tables>("external_fractions", {
      customers: {
        fields: { _id: "string", name: "string", points: "string" },
        indexes: {},
      },
    });
    await schema.waitForIndexes().run();
  });

  after(() => admin.close());

  it("is refused by a string field of Longs, which could not read a double back", async () => {
    const name = `Fraction ${new ObjectId().toHexString()}`;
    const key = CUSTOMER.toHexString();
    const writes = [
      () => Customers().insert({ name, points: 1.5 }).run(),
      () => Customers().get(key).update({ points: 1.5 }).run(),
    ];
    for (const write of writes) {
      const refusal = await write().then(
        () => undefined,
        (error: unknown) => error,
      );
      expect(refusal).to.deep.include({ kind: "invalid", fields: ["points"] });
    }
    expect(await Stored().countDocuments({ name })).to.equal(0);
    const kept = await Stored().countDocuments({
      _id: CUSTOMER,
      points: Long.fromNumber(17),
    });
    expect(kept).to.equal(1);
  });
});
