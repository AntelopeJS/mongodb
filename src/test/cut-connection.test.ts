import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { inspect } from "node:util";

import { internal as mongoInternal } from "@antelopejs/interface-mongodb";
import { Schema } from "@antelopejs/interface-database/schema";
import { MongoNetworkError, MongoServerSelectionError } from "mongodb";

import { GetOptions } from "../config";
import { Connect } from "../connection";
import { CloseCursor, ReadCursor } from "../implementations/database/query";
import { collectionName } from "../implementations/database/utils";
import { type CutMoment, RestartingServer } from "./restarting-server";

interface Row {
  _id: string;
  _instance: string;
  value: number;
}

const SCHEMA_ID = "cut-connection";
const TABLE = "rows";
const INSTANCE = "t";
const FIRST_ROW: Row = { _id: "first", _instance: INSTANCE, value: 1 };
const SECOND_ROW: Row = { _id: "second", _instance: INSTANCE, value: 2 };
const MOMENTS: CutMoment[] = ["end", "finish", "reset"];
const AWAY_MS = 300;
const SELECTION_TIMEOUT_MS = 1000;
const SETTLE_MS = 8000;
const REQ_ID = 7400;
const ROWS_PAST_FIRST_BATCH = 150;

/** What `query` settles to, or `"pending"` when it has not after {@link SETTLE_MS}. */
function settled<T>(query: Promise<T>): Promise<T | Error | "pending"> {
  return Promise.race([
    query.catch((error: unknown) => {
      assert.ok(error instanceof Error);
      return error;
    }),
    delay(SETTLE_MS, "pending" as const, { ref: false }),
  ]);
}

describe("a server that leaves", () => {
  let schema: Schema<{ rows: Row }>;
  let server: RestartingServer;

  const rows = () => schema.instance(INSTANCE).table(TABLE);

  const connectThroughRelay = async (serverSelectionTimeoutMS?: number) => {
    await Connect(
      `mongodb://127.0.0.1:${server.port}/?directConnection=true`,
      GetOptions().database,
      { serverSelectionTimeoutMS },
    );
    await rows().run();
  };

  const comeBackLater = async () => {
    await delay(AWAY_MS);
    await server.start();
  };

  before(async () => {
    schema = new Schema<{ rows: Row }>(SCHEMA_ID, {
      [TABLE]: { fields: {}, indexes: {} },
    });
    await schema.createInstance(INSTANCE).run();
  });

  beforeEach(async () => {
    await rows().delete().run();
    await rows().insert(FIRST_ROW).run();
    const { hosts } = (await mongoInternal.client).options;
    server = new RestartingServer(
      Number(hosts[0].port),
      collectionName(SCHEMA_ID, TABLE),
    );
    await server.start();
  });

  afterEach(async () => {
    await server.start();
    const { url, database, options } = GetOptions();
    await Connect(url, database, options);
    server.close();
  });

  for (const moment of MOMENTS) {
    it(`answers a read sent at the ${moment} of its connection once the server is back`, async function () {
      this.timeout(2 * SETTLE_MS);
      await connectThroughRelay();

      const [answer] = await Promise.all([
        settled(server.leaveAndSend(moment, () => rows().run())),
        comeBackLater(),
      ]);

      assert.deepEqual(answer, [FIRST_ROW]);
    });

    it(`sends an insert once when it is made at the ${moment} of its connection`, async function () {
      this.timeout(2 * SETTLE_MS);
      await connectThroughRelay();

      const [answer] = await Promise.all([
        settled(
          server.leaveAndSend(moment, () => rows().insert(SECOND_ROW).run()),
        ),
        comeBackLater(),
      ]);

      assert.deepEqual(answer, [SECOND_ROW._id]);
      assert.equal(server.arrivals("insert"), 1);
      assert.deepEqual(await rows().orderBy("_id").run(), [
        FIRST_ROW,
        SECOND_ROW,
      ]);
    });

    it(`refuses an update of many rows made at the ${moment} of its connection, and never sends it`, async function () {
      this.timeout(2 * SETTLE_MS);
      await connectThroughRelay();

      const [answer] = await Promise.all([
        settled(
          server.leaveAndSend(moment, () => rows().update({ value: 9 }).run()),
        ),
        comeBackLater(),
      ]);

      assert.ok(answer instanceof MongoNetworkError, inspect(answer));
      assert.equal(server.arrivals("update"), 0);
      assert.deepEqual(await rows().run(), [FIRST_ROW]);
    });
  }

  it("refuses a read once the server selection timeout has passed when the server stays away", async function () {
    this.timeout(2 * SETTLE_MS);
    await connectThroughRelay(SELECTION_TIMEOUT_MS);

    const answer = await settled(
      server.leaveAndSend("finish", () => rows().run()),
    );

    assert.ok(answer instanceof MongoServerSelectionError, inspect(answer));
  });

  it("refuses the next batch of a cursor that was open when the server left", async function () {
    this.timeout(2 * SETTLE_MS);
    await rows()
      .insert(
        Array.from({ length: ROWS_PAST_FIRST_BATCH }, (_, value) => ({
          _id: `row-${value}`,
          _instance: INSTANCE,
          value,
        })),
      )
      .run();
    await connectThroughRelay(SELECTION_TIMEOUT_MS);
    const stages = rows().build();
    await ReadCursor(REQ_ID, stages);

    const answer = await settled(
      server.leaveAndSend("finish", () => ReadCursor(REQ_ID, stages)),
    );
    await CloseCursor(REQ_ID);

    assert.ok(answer instanceof MongoNetworkError, inspect(answer));
  });
});
