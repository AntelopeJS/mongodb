import { expect } from "chai";
import { Schema } from "@antelopejs/interface-database/schema";

interface Row {
  _id: string;
  value?: number | null;
}

const INSTANCE = "falsy-defaults-tenant";

const schema = new Schema<{ rows: Row }>("falsy-defaults", {
  rows: { fields: {}, indexes: {} },
});

const rows = () => schema.instance(INSTANCE).table("rows").orderBy("_id");

describe("a default that is falsy", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await schema
      .instance(INSTANCE)
      .table("rows")
      .insert([{ _id: "a", value: 1 }, { _id: "b", value: null }, { _id: "c" }])
      .run();
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  it("replaces null and missing values through key() on a stream", async () => {
    expect(await rows().key("value", 0).run()).to.deep.equal([1, 0, 0]);
    expect(await rows().key("value", false).run()).to.deep.equal([
      1,
      false,
      false,
    ]);
    expect(await rows().key("value", "").run()).to.deep.equal([1, "", ""]);
  });

  it("replaces null and missing values through default() on a stream", async () => {
    const values = () => rows().key("value");
    expect(await values().default(0).run()).to.deep.equal([1, 0, 0]);
    expect(await values().default(false).run()).to.deep.equal([
      1,
      false,
      false,
    ]);
    expect(await values().default("").run()).to.deep.equal([1, "", ""]);
  });

  it("replaces null and missing values through key() in an expression", async () => {
    const answer = await rows()
      .map((row) => ({
        zero: row.key("value", 0),
        no: row.key("value", false),
        empty: row.key("value", ""),
      }))
      .run();
    expect(answer).to.deep.equal([
      { zero: 1, no: 1, empty: 1 },
      { zero: 0, no: false, empty: "" },
      { zero: 0, no: false, empty: "" },
    ]);
  });
});
