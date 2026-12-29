import { expect } from "chai";
import { Schema } from "@antelopejs/interface-database/schema";

import { useInstanceRows } from "./instance-hooks";

interface Row {
  _id: string;
  value?: number | boolean | string | null;
}

const INSTANCE = "falsy-defaults-tenant";

const schema = new Schema<{ rows: Row }>("falsy-defaults", {
  rows: { fields: {}, indexes: {} },
});

const rows = () => schema.instance(INSTANCE).table("rows").orderBy("_id");

describe("a default that is falsy", () => {
  useInstanceRows(schema, INSTANCE, "rows", [
    { _id: "a", value: 1 },
    { _id: "b", value: null },
    { _id: "c" },
    { _id: "d", value: 0 },
    { _id: "e", value: false },
    { _id: "f", value: "" },
  ]);

  it("replaces null and missing values through key() on a stream", async () => {
    expect(await rows().key("value", 0).run()).to.deep.equal([
      1,
      0,
      0,
      0,
      false,
      "",
    ]);
    expect(await rows().key("value", false).run()).to.deep.equal([
      1,
      false,
      false,
      0,
      false,
      "",
    ]);
    expect(await rows().key("value", "").run()).to.deep.equal([
      1,
      "",
      "",
      0,
      false,
      "",
    ]);
  });

  it("replaces null and missing values through default() on a stream", async () => {
    const values = () => rows().key("value");
    expect(await values().default(0).run()).to.deep.equal([
      1,
      0,
      0,
      0,
      false,
      "",
    ]);
    expect(await values().default(false).run()).to.deep.equal([
      1,
      false,
      false,
      0,
      false,
      "",
    ]);
    expect(await values().default("").run()).to.deep.equal([
      1,
      "",
      "",
      0,
      false,
      "",
    ]);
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
      { zero: 0, no: 0, empty: 0 },
      { zero: false, no: false, empty: false },
      { zero: "", no: "", empty: "" },
    ]);
  });
});
