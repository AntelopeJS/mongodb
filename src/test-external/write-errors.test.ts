import { expect } from "chai";
import type { MongoClient } from "mongodb";
import { IsDuplicateKeyError } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

import { AdminClient, CLIENT_DATABASE } from "./fixture";

const VOUCHERS = "vouchers";
const CODE_INDEX = "code_ci";

describe("the errors of an external write name what broke", () => {
  let admin: MongoClient;
  let schema: Schema;

  function Vouchers() {
    return schema.instance().table(VOUCHERS);
  }

  async function Refusal<T>(work: Promise<T>): Promise<Error> {
    try {
      await work;
    } catch (error) {
      if (error instanceof Error) {
        return error;
      }
    }
    throw new Error("the write was expected to be refused");
  }

  before(async () => {
    admin = await AdminClient();
    const db = admin.db(CLIENT_DATABASE);
    const vouchers = await db.createCollection<{ _id: string; code: string }>(
      VOUCHERS,
      {
        validator: {
          $jsonSchema: {
            properties: { _id: {}, code: { bsonType: "string" } },
            additionalProperties: false,
          },
        },
      },
    );
    await vouchers.createIndex(
      { code: 1 },
      {
        unique: true,
        name: CODE_INDEX,
        collation: { locale: "en", strength: 2 },
      },
    );
    await vouchers.insertMany([
      { _id: "first", code: "spring" },
      { _id: "second", code: "summer" },
    ]);
    schema = new Schema("external_vouchers", {
      [VOUCHERS]: {
        fields: { _id: "string", code: "string", owner: "string" },
        indexes: {},
      },
    });
  });

  after(async () => {
    await admin.db(CLIENT_DATABASE).collection(VOUCHERS).drop();
    await admin.close();
  });

  it("names the index with a collation, and its fields, of a duplicate key", async () => {
    const refusals = [
      await Refusal(Vouchers().insert({ _id: "third", code: "SPRING" }).run()),
      await Refusal(Vouchers().get("second").update({ code: "SPRING" }).run()),
    ];
    for (const refusal of refusals) {
      expect(IsDuplicateKeyError(refusal)).to.equal(true);
      expect(refusal).to.deep.include({ index: CODE_INDEX, fields: ["code"] });
    }
  });

  it("names the property that a validator allows no document to hold", async () => {
    const refusal = await Refusal(
      Vouchers().insert({ _id: "third", code: "autumn", owner: "ann" }).run(),
    );
    expect(refusal).to.deep.include({ kind: "invalid", fields: ["owner"] });
  });
});
