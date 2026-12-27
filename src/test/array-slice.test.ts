import { expect } from "chai";
import { Schema } from "@antelopejs/interface-database/schema";

interface Row {
  _id: string;
  list: number[];
  none: number[];
  end: number;
}

const INSTANCE = "array-slice-tenant";

const schema = new Schema<{ rows: Row }>("array-slice", {
  rows: { fields: {}, indexes: {} },
});

const row = () => schema.instance(INSTANCE).table("rows").get("a");

describe("slice of an array value", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await schema
      .instance(INSTANCE)
      .table("rows")
      .insert({ _id: "a", list: [1, 2, 3], none: [], end: 1 })
      .run();
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  it("answers no element when the end is not past the start", async () => {
    const answer = await row()
      .do((value) => ({
        zeroEnd: value.key("list").slice(0, 0),
        sameEnd: value.key("list").slice(1, 1),
        endBefore: value.key("list").slice(2, 1),
        computedEnd: value.key("list").slice(1, value.key("end")),
      }))
      .run();
    expect(answer).to.deep.equal({
      zeroEnd: [],
      sameEnd: [],
      endBefore: [],
      computedEnd: [],
    });
  });

  it("answers no element of an empty array", async () => {
    const answer = await row()
      .do((value) => ({
        open: value.key("none").slice(0),
        closed: value.key("none").slice(0, 2),
      }))
      .run();
    expect(answer).to.deep.equal({ open: [], closed: [] });
  });

  it("keeps the elements from the start up to the end", async () => {
    const answer = await row()
      .do((value) => ({
        open: value.key("list").slice(1),
        closed: value.key("list").slice(1, 2),
        past: value.key("list").slice(2, 9),
        last: value.key("list").slice(-1),
      }))
      .run();
    expect(answer).to.deep.equal({
      open: [2, 3],
      closed: [2],
      past: [3],
      last: [3],
    });
  });
});
