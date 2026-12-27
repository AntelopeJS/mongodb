import { expect } from "chai";
import { Schema } from "@antelopejs/interface-database/schema";

interface Row {
  _id: string;
  name?: string;
  ref?: string;
  n?: number;
}

const INSTANCE = "empty-answers-tenant";

const schema = new Schema<{ rows: Row }>("empty-answers", {
  rows: { fields: {}, indexes: { ref: {} } },
});

const rows = () => schema.instance(INSTANCE).table("rows");

describe("a query that meets no row", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await rows()
      .insert([
        { _id: "a", name: "A" },
        { _id: "b", ref: "a", n: 2 },
      ])
      .run();
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  it("answers the default of a row that does not exist", async () => {
    const guest = { _id: "guest", name: "Guest" };
    const missing = () => rows().get("nobody");

    expect(await missing().default(guest).run()).to.deep.equal(guest);
    expect(await missing().key("name", "N/A").run()).to.equal("N/A");
    expect(await missing().key("name").default("N/A").run()).to.equal("N/A");
    expect(await missing().default(guest).key("name").run()).to.equal("Guest");
    expect(await missing().run()).to.equal(undefined);
    expect(await rows().getAll("nobody").count().default(5).run()).to.equal(0);
    expect(await rows().get("a").key("name", "N/A").run()).to.equal("A");
  });

  it("answers no default in place of a value computed from it", async () => {
    const shout = await rows()
      .get("nobody")
      .key("name", "n/a")
      .do((name) => name.upcase())
      .run();

    expect(shout).to.not.equal("n/a");
  });

  it("counts and sums no row to 0, and applies a default, in a read of another table", async () => {
    const answer = await rows()
      .orderBy("_id")
      .map((row) => {
        const referrers = rows().getAll(row.key("_id"), "ref");
        return {
          count: referrers.count(),
          sum: referrers.sum("n"),
          first: rows().get(row.key("ref").cast<string>()).key("name", "none"),
        };
      })
      .run();

    expect(answer).to.deep.equal([
      { count: 1, sum: 2, first: "none" },
      { count: 0, sum: 0, first: "A" },
    ]);
  });

  it("inserts an empty list as no row, with or without a conflict mode", async () => {
    expect(await rows().insert([]).run()).to.deep.equal([]);
    expect(await rows().insert([], { conflict: "update" }).run()).to.deep.equal(
      [],
    );
  });
});
