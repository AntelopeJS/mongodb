import assert from "node:assert/strict";
import { Schema } from "@antelopejs/interface-database/schema";

interface Row {
  _id?: string;
  name: string;
}

const INSTANCE = "caller-docs";

describe("writing caller-owned documents", () => {
  let schema: Schema<{ rows: Row }>;

  before(async () => {
    schema = new Schema<{ rows: Row }>("caller-documents", {
      rows: { fields: {}, indexes: {} },
    });
    await schema.createInstance(INSTANCE).run();
  });

  it("leaves inserted documents unchanged", async () => {
    const single: Row = { name: "a" };
    const many: Row[] = [{ name: "b" }, { _id: "c", name: "c" }];
    await schema.instance(INSTANCE).table("rows").insert(single).run();
    await schema.instance(INSTANCE).table("rows").insert(many).run();
    assert.deepEqual(single, { name: "a" });
    assert.deepEqual(many, [{ name: "b" }, { _id: "c", name: "c" }]);
  });

  it("leaves a replacement document unchanged", async () => {
    await schema
      .instance(INSTANCE)
      .table("rows")
      .insert({ _id: "r", name: "old" })
      .run();
    const replacement: Row = { _id: "r", name: "new" };
    await schema
      .instance(INSTANCE)
      .table("rows")
      .get("r")
      .replace(replacement)
      .run();
    assert.deepEqual(replacement, { _id: "r", name: "new" });
  });
});
