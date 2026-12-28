import { expect } from "chai";
import { randomUUID } from "node:crypto";
import { IsDuplicateKeyError } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

import * as connection from "../connection";
import { SchemaInitialized } from "../schema-initialization";
import { collectionName } from "../implementations/database/utils";

type Row = { _id: string } & Partial<Record<`writer${number}`, boolean>>;

interface RowTables {
  rows: Row;
}

const SCHEMA_ID = "conflict-insert-race";
const TABLE = "rows";
const TENANT = "tenant-one";
const OTHER_TENANT = "tenant-two";
const WRITERS = 8;
const ROUNDS = 20;
/** Fewer rows than a conflict insert first sends as plain inserts, so the writers race in the upserts. */
const BATCH_SIZE = 50;
const RACE_TIMEOUT_MS = 120_000;

const writerField = (writer: number) => `writer${writer}` as const;

function writerRow(_id: string, writer: number): Row {
  const row: Row = { _id };
  row[writerField(writer)] = true;
  return row;
}

describe("insert with conflict: concurrent writers", () => {
  let schema: Schema<RowTables>;

  before(async () => {
    const collection = await connection.GetCollection(
      collectionName(SCHEMA_ID, TABLE),
    );
    await collection.drop().catch(() => undefined);
    schema = new Schema<RowTables>(SCHEMA_ID, {
      [TABLE]: { fields: {}, indexes: {} },
    });
    await SchemaInitialized(SCHEMA_ID);
  });

  const rows = (tenant = TENANT) => schema.instance(tenant).table(TABLE);

  async function refusalsOfRace(
    ids: string[],
    conflict: "update" | "replace",
  ): Promise<PromiseSettledResult<unknown>[]> {
    const writes = Array.from({ length: WRITERS }, (_, writer) =>
      rows()
        .insert(
          ids.map((_id) => writerRow(_id, writer)),
          { conflict },
        )
        .run(),
    );
    const results = await Promise.allSettled(writes);
    return results.filter((result) => result.status === "rejected");
  }

  async function storedRows(ids: string[]): Promise<Row[]> {
    return rows().getAll(ids).run();
  }

  it("applies every concurrent update of a batch of new _ids", async () => {
    for (let round = 0; round < ROUNDS; round++) {
      const ids = Array.from({ length: BATCH_SIZE }, () => randomUUID());

      expect(await refusalsOfRace(ids, "update")).to.deep.equal([]);

      const stored = await storedRows(ids);
      expect(stored).to.have.length(BATCH_SIZE);
      for (const row of stored) {
        for (let writer = 0; writer < WRITERS; writer++) {
          expect(row).to.have.property(writerField(writer), true);
        }
      }
    }
  }).timeout(RACE_TIMEOUT_MS);

  it("resolves every concurrent replace of a batch of new _ids", async () => {
    for (let round = 0; round < ROUNDS; round++) {
      const ids = Array.from({ length: BATCH_SIZE }, () => randomUUID());
      expect(await refusalsOfRace(ids, "replace")).to.deep.equal([]);
    }
  }).timeout(RACE_TIMEOUT_MS);

  it("refuses a batch at the row another instance holds and keeps the rows before it", async () => {
    const ids = Array.from({ length: 4 }, () => randomUUID());
    await rows(OTHER_TENANT).insert(writerRow(ids[2], 0)).run();

    const error = await rows()
      .insert(
        ids.map((_id) => writerRow(_id, 1)),
        { conflict: "update" },
      )
      .run()
      .then(
        () => undefined,
        (reason: unknown) => reason,
      );

    expect(IsDuplicateKeyError(error)).to.equal(true);
    expect((await storedRows(ids)).map((row) => row._id)).to.have.members(
      ids.slice(0, 2),
    );
    expect(await rows(OTHER_TENANT).get(ids[2]).run()).not.to.have.property(
      "writer1",
    );
  });
});
