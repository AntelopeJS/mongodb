import assert from "node:assert/strict";
import { Schema } from "@antelopejs/interface-database/schema";

interface NestedRow {
  _id: string;
  n: number;
  nested?: string | null;
}

const SCHEMA_ID = "read-cursor-end";
const INSTANCE = "t";

let schema: Schema<{ nested: NestedRow }>;

describe("reading a cursor in batches", () => {
  before(async () => {
    schema = new Schema<{ nested: NestedRow }>(SCHEMA_ID, {
      nested: { fields: {}, indexes: {} },
    });
    await schema.createInstance(INSTANCE).run();
    await schema
      .instance(INSTANCE)
      .table("nested")
      .insert([
        { _id: "a", n: 1, nested: "x" },
        { _id: "b", n: 2, nested: null },
        { _id: "c", n: 3 },
        { _id: "d", n: 4, nested: "y" },
        { _id: "e", n: 5, nested: null },
        { _id: "f", n: 6 },
      ])
      .run();
  });

  it("yields every mapped row, null and missing values included, as run() does", async () => {
    const query = schema
      .instance(INSTANCE)
      .table("nested")
      .orderBy("n")
      .map((row) => row.key("nested"));
    const cursorValues: unknown[] = [];
    for await (const value of query.cursor()) {
      cursorValues.push(value);
    }
    const expected = ["x", null, null, "y", null, null];
    assert.deepEqual(cursorValues, expected, "the cursor yields every row");
    assert.deepEqual(await query.run(), expected, "run() returns every row");
  });
});
