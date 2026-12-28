import { expect } from "chai";
import { IsDuplicateKeyError } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

import { GetDatabase } from "../connection";

interface Row {
  _id: string;
  first?: boolean;
  second?: boolean;
}

const SCHEMA_ID = "long-conflict-inserts";
const TENANT = "tenant-one";
const OTHER_TENANT = "tenant-two";
const ROWS = 200;

const schema = new Schema<{ rows: Row }>(SCHEMA_ID, {
  rows: { fields: {}, indexes: {} },
});
const rows = (tenant = TENANT) => schema.instance(tenant).table("rows");
const ids = Array.from({ length: ROWS }, (_, at) => `row-${1000 + at}`);
const batch = ids.map((_id): Row => ({ _id, second: true }));

/** How many update operations the server has run since it started. */
async function serverUpdates(): Promise<number> {
  const database = await GetDatabase();
  const status = await database.admin().serverStatus();
  const count: unknown = status.opcounters.update;
  return Number(count);
}

describe("a long insert with conflict", () => {
  before(async () => {
    await schema.createInstance(TENANT).run();
    await schema.createInstance(OTHER_TENANT).run();
  });

  afterEach(async () => {
    await rows().delete().run();
    await rows(OTHER_TENANT).delete().run();
  });

  after(async () => {
    await schema.destroyInstance(TENANT).run();
    await schema.destroyInstance(OTHER_TENANT).run();
  });

  it("writes new rows without an update for each of them", async () => {
    const start = await serverUpdates();

    const written = await rows().insert(batch, { conflict: "update" }).run();

    expect((await serverUpdates()) - start).to.be.below(ROWS / 2);
    expect(written).to.deep.equal(ids);
    expect(await rows().count().run()).to.equal(ROWS);
  });

  for (const conflict of ["update", "replace"] as const) {
    it(`applies each ${conflict} in order to a stored row, and to a new one named twice`, async () => {
      const [stored, twice] = [ids[50], ids[150]];
      await rows().insert({ _id: stored, first: true }).run();

      await rows()
        .insert([{ _id: twice, first: true }, ...batch], { conflict })
        .run();

      const kept = conflict === "update" ? { first: true } : {};
      for (const id of [stored, twice]) {
        expect(await rows().get(id).run()).to.deep.equal({
          _id: id,
          _instance: TENANT,
          ...kept,
          second: true,
        });
      }
      expect(await rows().count().run()).to.equal(ROWS);
    });
  }

  it("stops at a row another instance holds, and keeps the rows before it", async () => {
    await rows(OTHER_TENANT).insert({ _id: ids[150], first: true }).run();

    const error = await rows()
      .insert(batch, { conflict: "update" })
      .run()
      .then(
        () => undefined,
        (reason: unknown) => reason,
      );

    expect(IsDuplicateKeyError(error)).to.equal(true);
    const stored = await rows().orderBy("_id").key("_id").run();
    expect(stored).to.deep.equal(ids.slice(0, 150));
    expect(await rows(OTHER_TENANT).get(ids[150]).run()).to.deep.equal({
      _id: ids[150],
      _instance: OTHER_TENANT,
      first: true,
    });
  });
});
