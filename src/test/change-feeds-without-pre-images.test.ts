import assert from "node:assert";
import { setTimeout as sleep } from "node:timers/promises";
import { expect } from "chai";
import type { Query } from "@antelopejs/interface-database";
import type { Changes } from "@antelopejs/interface-database/common";
import { CROSS_INSTANCE, Schema } from "@antelopejs/interface-database/schema";

import { GetCollection } from "../connection";
import { collectionName } from "../implementations/database/utils";

interface Row {
  _id: string;
  n: number;
}

type Event = [type: string, before: unknown, after: unknown];

const SCHEMA_ID = "change-feeds-without-pre-images";
const INSTANCE = "tenant";
const PROBES = 25;
const PROBE_INTERVAL_MS = 200;
/** A value of `n` that only the last write holds. */
const LAST = 4;

const schema = new Schema<{ rows: Row }>(SCHEMA_ID, {
  rows: { fields: {}, indexes: {} },
});

const rows = () => schema.instance(INSTANCE).table("rows");
const everyRow = () => schema.instance(CROSS_INSTANCE).table("rows");
const stored = (n: number) => ({ _id: "watched", n, _instance: INSTANCE });

async function recordPreImages(enabled: boolean): Promise<void> {
  const collection = await GetCollection(collectionName(SCHEMA_ID, "rows"));
  await collection.db.command({
    collMod: collection.collectionName,
    changeStreamPreAndPostImages: { enabled },
  });
}

function put(n: number) {
  return rows().insert({ _id: "watched", n }, { conflict: "replace" }).run();
}

/**
 * The events `query` delivers for `write`, once a write of the watched row shows that the feed is
 * open, and up to the one that stores `LAST`.
 */
async function eventsOf(
  query: Query<Changes<unknown>[]>,
  write: () => Promise<void>,
): Promise<Event[]> {
  const feed = query.cursor();
  const events: Event[] = [];
  const holds = ([, , after]: Event, n: number) =>
    JSON.stringify(after ?? null).includes(String(n));
  const next = async (): Promise<Event> => {
    const step = await feed.next();
    assert(!step.done, "the feed goes on");
    const { changeType, oldValue, newValue } = step.value;
    return [changeType, oldValue, newValue];
  };
  try {
    const first = next();
    const opened = first.then(() => true);
    let isOpen = false;
    for (let probe = 0; !isOpen; probe += 1) {
      expect(probe, "the feed opens").to.be.below(PROBES);
      await put(probe % 2);
      isOpen = await Promise.race([opened, sleep(PROBE_INTERVAL_MS, false)]);
    }
    await put(2);
    while (!holds(await next(), 2)) {}
    await write();
    await put(LAST);
    for (;;) {
      const event = await next();
      if (holds(event, LAST)) {
        return events;
      }
      events.push(event);
    }
  } finally {
    await feed.return();
  }
}

async function writeBothRows() {
  await put(3);
  await rows().get("other").delete().run();
  await rows().get("watched").delete().run();
}

describe("a change feed of every instance, on a collection without pre-images", function () {
  this.timeout(10_000);

  beforeEach(async () => {
    await schema.createInstance(INSTANCE).run();
    await rows().insert({ _id: "other", n: 9 }).run();
    await recordPreImages(false);
  });

  afterEach(async () => {
    await recordPreImages(true);
    await schema.destroyInstance(INSTANCE).run();
  });

  it("answers no old value, since the server recorded none", async () => {
    expect(await eventsOf(everyRow().changes(), writeBothRows)).to.deep.equal([
      ["modified", undefined, stored(3)],
      ["removed", undefined, undefined],
      ["removed", undefined, undefined],
    ]);
  });

  it("answers no old value through a map either", async () => {
    const values = everyRow().map((row) => ({ value: row.key("n") }));
    expect(await eventsOf(values.changes(), writeBothRows)).to.deep.equal([
      ["modified", undefined, { value: 3 }],
      ["removed", undefined, undefined],
      ["removed", undefined, undefined],
    ]);
  });

  it("still delivers the changes and the delete of the row get() names, and of no other", async () => {
    const feed = everyRow().get("watched").changes();
    expect(await eventsOf(feed, writeBothRows)).to.deep.equal([
      ["modified", undefined, stored(3)],
      ["removed", undefined, undefined],
    ]);
  });

  it("refuses a filter, which cannot tell whether a deleted row passed it", async () => {
    const feed = everyRow()
      .filter((row) => row.key("n").lt(5))
      .changes()
      .cursor();
    try {
      const answer = await Promise.race([
        feed.next().then(
          () => "opened",
          (error: unknown) => String(error),
        ),
        sleep(PROBES * PROBE_INTERVAL_MS, "still waits"),
      ]);
      expect(answer)
        .to.contain("pre-images")
        .and.to.contain(`collMod: "${collectionName(SCHEMA_ID, "rows")}"`);
    } finally {
      await feed.return();
    }
  });

  it("delivers no delete through a filter when that one event recorded no old value", async () => {
    await recordPreImages(true);
    const feed = everyRow()
      .filter((row) => row.key("n").lt(5))
      .changes();
    const events = await eventsOf(feed, async () => {
      await recordPreImages(false);
      await writeBothRows();
    });
    expect(events).to.deep.equal([["modified", undefined, stored(3)]]);
  });
});
