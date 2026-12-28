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
const ROUNDS = 3;
const PAGE = 1000;

const schema = new Schema<{ tasks: Task }>(SCHEMA_ID, {
  tasks: { fields: {}, indexes: {} },
});
const tasks = () => schema.instance(INSTANCE).table("tasks").orderBy("_id");

/** The longest time the process did nothing else while `read` ran, over the best of a few rounds. */
async function longestPause(read: () => Promise<void>): Promise<number> {
  const pauses: number[] = [];
  for (let round = 0; round < ROUNDS; round += 1) {
    let isReading = true;
    let last = performance.now();
    let longest = 0;
    const beat = () => {
      const now = performance.now();
      longest = Math.max(longest, now - last);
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
    beat();
    pauses.push(longest);
  }
  return Math.min(...pauses);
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
  let wholeReply: number;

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
    wholeReply = await longestPause(async () => {
      await stored.find().toArray();
    });
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  it("lets other work run while run() decodes them", async () => {
    const pause = await longestPause(async () => {
      expect(await tasks().run()).to.have.lengthOf(ROWS);
    });

    expect(pause).to.be.below(wholeReply / 2);
  });

  it("lets other work run while a cursor decodes them", async () => {
    const pause = await longestPause(async () => {
      let read = 0;
      for await (const _ of tasks().cursor()) {
        read += 1;
        if (read % 250 === 0) {
          await new Promise(setImmediate);
        }
      }
      expect(read).to.equal(ROWS);
    });

    expect(pause).to.be.below(wholeReply / 2);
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
