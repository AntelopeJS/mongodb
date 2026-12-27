import { expect } from "chai";
import type { Query } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

interface Row {
  _id: string;
  n: number;
}

const INSTANCE = "cursor-answers-tenant";

const schema = new Schema<{ rows: Row }>("cursor-answers", {
  rows: { fields: {}, indexes: {} },
});

const rows = () => schema.instance(INSTANCE).table("rows");

async function read(query: Query<unknown>): Promise<unknown[]> {
  const values: unknown[] = [];
  for await (const value of query) {
    values.push(value);
  }
  return values;
}

async function failure(query: Query<unknown>): Promise<string> {
  return read(query).then(
    (values) => `answered ${JSON.stringify(values)}`,
    (error: unknown) => String(error),
  );
}

describe("a cursor on a query that is not a plain stream", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await rows().insert({ _id: "a", n: 1 }).run();
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  it("yields the 0 that run() answers for a count or a sum of no row", async () => {
    const none = rows().filter((row) => row.key("n").gt(9));

    expect(await read(none.count())).to.deep.equal([0]);
    expect(await read(none.sum("n"))).to.deep.equal([0]);
    expect(await read(rows().count())).to.deep.equal([1]);
  });

  it("yields each id that run() answers for the list of instances", async () => {
    const other = `${INSTANCE}-other`;
    await schema.createInstance(other).run();

    expect(await read(schema.listInstances())).to.have.members([
      INSTANCE,
      other,
    ]);

    await schema.destroyInstance(other).run();
    await schema.destroyInstance(INSTANCE).run();
    expect(await read(schema.listInstances())).to.deep.equal([]);
    await schema.createInstance(INSTANCE).run();
    await rows().insert({ _id: "a", n: 1 }).run();
  });

  it("refuses each write by its name, and leaves the table as it was", async () => {
    const writes: [string, Query<unknown>][] = [
      ["insert", rows().insert({ _id: "b", n: 2 })],
      ["update", rows().update({ n: 3 })],
      ["replace", rows().get("a").replace({ _id: "a", n: 4 })],
      ["delete", rows().delete()],
      ["createInstance", schema.createInstance("cursor-made")],
      ["destroyInstance", schema.destroyInstance(INSTANCE)],
    ];

    for (const [name, write] of writes) {
      expect(await failure(write)).to.contain(`'${name}' stage writes`);
    }
    expect(await rows().run()).to.deep.equal([
      { _id: "a", n: 1, _instance: INSTANCE },
    ]);
  });
});
