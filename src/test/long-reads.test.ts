import { expect } from "chai";
import type { CommandStartedEvent } from "mongodb";
import { Schema } from "@antelopejs/interface-database/schema";

import { GetCollection, GetDatabase } from "../connection";
import { collectionName } from "../implementations/database/utils";

interface Task {
  _id: string;
  position: number;
  title: string;
  tags: string[];
}

const SCHEMA_ID = "long-reads";
const INSTANCE = "tenant";
const ROWS = 30_000;
const PAGE = 1000;
/** Shorter than the 5 ms a read decodes for before it yields, and longer than an idle turn. */
const BUSY_TURN_MS = 4;
/** Decoding the rows in one go keeps a turn busy once per reply, and the rows take two replies. */
const FEWEST_YIELDS = 6;

const schema = new Schema<{ tasks: Task }>(SCHEMA_ID, {
  tasks: { fields: {}, indexes: {} },
});
const tasks = () => schema.instance(INSTANCE).table("tasks").orderBy("_id");

/** How many turns `read` kept the process busy for: a slower machine takes more of them, never fewer. */
async function busyTurns(read: () => Promise<void>): Promise<number> {
  let isReading = true;
  let last = performance.now();
  let turns = 0;
  const beat = () => {
    const now = performance.now();
    turns += now - last >= BUSY_TURN_MS ? 1 : 0;
    last = now;
    if (isReading) {
      setImmediate(beat);
    }
  };
  beat();
  try {
    await read();
  } finally {
    isReading = false;
  }
  return turns;
}

/** How many times `read` goes back to the server for more rows. */
async function furtherTrips(read: () => Promise<void>): Promise<number> {
  const { client } = await GetDatabase();
  let trips = 0;
  const count = (event: CommandStartedEvent) => {
    trips += event.commandName === "getMore" ? 1 : 0;
  };
  client.on("commandStarted", count);
  try {
    await read();
  } finally {
    client.off("commandStarted", count);
  }
  return trips;
}

describe("a read of many rows", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await tasks().count().run();
    const stored = await GetCollection(collectionName(SCHEMA_ID, "tasks"));
    await stored.insertMany(
      Array.from({ length: ROWS }, (_, position) => ({
        title: `Task ${position}`,
        position,
        tags: ["open", "late", `t${position % 40}`],
        _instance: INSTANCE,
      })),
    );
  });

  after(async () => {
    await (await GetCollection(collectionName(SCHEMA_ID, "tasks"))).drop();
    await schema.destroyInstance(INSTANCE).run();
  });

  it("lets other work run while run() decodes them", async () => {
    const turns = await busyTurns(async () => {
      expect(await tasks().run()).to.have.lengthOf(ROWS);
    });

    expect(turns).to.be.at.least(FEWEST_YIELDS);
  });

  it("lets other work run while a cursor decodes them", async () => {
    const turns = await busyTurns(async () => {
      let read = 0;
      for await (const _ of tasks().cursor()) {
        read += 1;
        if (read % 250 === 0) {
          await new Promise(setImmediate);
        }
      }
      expect(read).to.equal(ROWS);
    });

    expect(turns).to.be.at.least(FEWEST_YIELDS);
  });

  it("answers a page of 1,000 rows of run() in one trip, while a cursor takes its rows in batches", async () => {
    const page = tasks().slice(0, PAGE);

    const runTrips = await furtherTrips(async () => {
      expect(await page.run()).to.have.lengthOf(PAGE);
    });
    const cursorTrips = await furtherTrips(async () => {
      let read = 0;
      for await (const _ of page.cursor()) {
        read += 1;
      }
      expect(read).to.equal(PAGE);
    });

    expect(runTrips).to.equal(0);
    expect(cursorTrips).to.equal(1);
  });
});
