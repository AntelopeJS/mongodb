import { expect } from "chai";
import type { Stream } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

interface Row {
  _id: string;
  level: number;
  time: number;
}

const INSTANCE = "chained-orderby-tenant";
const SERVER_SORT_KEYS = 32;
const PAGE = 3;

const schema = new Schema<{ rows: Row }>("chained-orderby", {
  rows: {
    fields: {},
    indexes: {
      level: {},
      time: {},
      timeId: { fields: ["time", "_id"] },
    },
  },
});

const table = () => schema.instance(INSTANCE).table("rows");

/** Inserted out of order: `level` and `time` each split the rows in two halves of four that tie. */
const ROWS: Row[] = [
  { _id: "f", level: 1, time: 20 },
  { _id: "b", level: 2, time: 10 },
  { _id: "e", level: 1, time: 10 },
  { _id: "a", level: 1, time: 20 },
  { _id: "d", level: 2, time: 20 },
  { _id: "c", level: 2, time: 10 },
  { _id: "h", level: 1, time: 10 },
  { _id: "g", level: 2, time: 20 },
];

async function Ids(rows: Stream<Row>): Promise<string> {
  const answered = await rows.run();
  return answered.map((row) => row._id).join("");
}

async function Seed() {
  await schema.createInstance(INSTANCE).run();
  await table().insert(ROWS).run();
}

async function Clear() {
  await table().delete().run();
  await schema.destroyInstance(INSTANCE).run();
}

describe("chained orderBy", () => {
  before(Seed);
  after(Clear);

  it("breaks the ties of the last of two orders by the first, not by insertion order", async () => {
    expect(
      await Ids(table().orderBy("_id", "desc").orderBy("level", "asc")),
    ).to.equal("hfeagdcb");
    expect(
      await Ids(table().orderBy("_id", "asc").orderBy("time", "desc")),
    ).to.equal("adfgbceh");
  });

  it("ranks three orders from the last to the first, each in its own direction", async () => {
    expect(
      await Ids(
        table()
          .orderBy("_id", "asc")
          .orderBy("time", "desc")
          .orderBy("level", "asc"),
      ),
    ).to.equal("afehdgbc");
    expect(
      await Ids(
        table()
          .orderBy("_id", "desc")
          .orderBy("time", "asc")
          .orderBy("level", "desc"),
      ),
    ).to.equal("cbgdhefa");
  });

  it("pages tied rows with slice without repeating or missing one", async () => {
    const pages: string[] = [];
    for (let offset = 0; offset < ROWS.length; offset += PAGE) {
      pages.push(
        await Ids(
          table()
            .orderBy("_id", "asc")
            .orderBy("time", "desc")
            .orderBy("level", "asc")
            .slice(offset, PAGE),
        ),
      );
    }
    expect(pages).to.deep.equal(["afe", "hdg", "bc"]);
  });

  for (const [level, time, pages] of [
    ["asc", "asc", ["eha", "fbc", "dg"]],
    ["asc", "desc", ["fah", "egd", "cb"]],
    ["desc", "asc", ["bcd", "geh", "af"]],
    ["desc", "desc", ["gdc", "bfa", "he"]],
  ] as const) {
    it(`pages rows that tie on level ${level} and time ${time} by both, then by _id`, async () => {
      const read: string[] = [];
      for (let offset = 0; offset < ROWS.length; offset += PAGE) {
        read.push(
          await Ids(
            table()
              .orderBy("time", time)
              .orderBy("level", level)
              .slice(offset, PAGE),
          ),
        );
      }
      expect(read).to.deep.equal(pages);
    });
  }

  it("orders a field named twice by its last direction, not its first", async () => {
    expect(
      await Ids(
        table()
          .orderBy("_id", "asc")
          .orderBy("time", "asc")
          .orderBy("level", "asc")
          .orderBy("time", "desc"),
      ),
    ).to.equal("afdgehbc");
  });

  it("breaks ties by every field of an earlier compound index, in their order", async () => {
    expect(
      await Ids(table().orderBy("timeId", "desc").orderBy("level", "asc")),
    ).to.equal("fahegdcb");
  });

  it("drops the first orders rather than send more sort keys than MongoDB takes", async () => {
    let rows: Stream<Row> = table();
    for (let key = 0; key < SERVER_SORT_KEYS; key++) {
      rows = rows.orderBy(`absent${key}`);
    }
    expect(
      await Ids(
        rows
          .orderBy("_id", "asc")
          .orderBy("time", "desc")
          .orderBy("level", "asc"),
      ),
    ).to.equal("afehdgbc");
  });
});

describe("chained orderBy around another stage", () => {
  before(Seed);
  after(Clear);

  it("sorts only the rows of an earlier slice, not the table before it", async () => {
    expect(
      await Ids(
        table().orderBy("_id", "asc").slice(0, 4).orderBy("timeId", "desc"),
      ),
    ).to.equal("dacb");
    expect(
      await Ids(
        table()
          .orderBy("_id", "asc")
          .slice(0, 4)
          .orderBy("_id", "desc")
          .orderBy("time", "asc"),
      ),
    ).to.equal("cbda");
  });

  it("keeps the earlier order through a filter", async () => {
    expect(
      await Ids(
        table()
          .orderBy("_id", "desc")
          .filter((row) => row.key("level").eq(1))
          .orderBy("time", "asc"),
      ),
    ).to.equal("hefa");
  });

  it("composes in a group mapper, for one ordered field and for two", async () => {
    const one = await table()
      .group("level", (rows, level) => ({
        level,
        up: rows
          .orderBy("_id", "desc")
          .orderBy("time", "asc")
          .map((row) => row.key("_id")),
      }))
      .orderBy("level")
      .run();
    expect(one).to.deep.equal([
      { level: 1, up: ["h", "e", "f", "a"] },
      { level: 2, up: ["c", "b", "g", "d"] },
    ]);
    const two = await table()
      .group("level", (rows, level) => ({
        level,
        up: rows
          .orderBy("_id", "desc")
          .orderBy("time", "asc")
          .map((row) => row.key("_id")),
        down: rows
          .orderBy("_id", "asc")
          .orderBy("time", "desc")
          .map((row) => row.key("_id")),
      }))
      .orderBy("level")
      .run();
    expect(two).to.deep.equal([
      { level: 1, up: ["h", "e", "f", "a"], down: ["a", "f", "e", "h"] },
      { level: 2, up: ["c", "b", "g", "d"], down: ["d", "g", "b", "c"] },
    ]);
  });
});
