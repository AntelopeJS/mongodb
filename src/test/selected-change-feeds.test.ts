import assert from "node:assert";
import { expect } from "chai";
import type { Query } from "@antelopejs/interface-database";
import type { Changes } from "@antelopejs/interface-database/common";
import { Schema } from "@antelopejs/interface-database/schema";

interface Row {
  _id: string;
  tag: string;
  n: number;
}

type Event = [type: string, before: unknown, after: unknown];

const INSTANCE = "selected-change-feeds-tenant";
const RETRY_MS = 200;
/** The writes that wait for a feed to open, half the time a test has. */
const PROBES = 25;
const LAST = 999;

const schema = new Schema<{ rows: Row }>("selected-change-feeds", {
  rows: { fields: {}, indexes: { tag: {} } },
});

const rows = () => schema.instance(INSTANCE).table("rows");
const watched = (n: number, tag = "x"): Row => ({ _id: "watched", tag, n });
const stored = (n: number, tag = "x") => ({
  ...watched(n, tag),
  _instance: INSTANCE,
});

function put(row: Row) {
  return rows().insert(row, { conflict: "replace" }).run();
}

/**
 * The events `query` delivers for `write`, between a first write that shows the feed is open and an
 * insert of the watched row with `LAST`.
 */
async function eventsOf(
  query: Query<Changes<unknown>[]>,
  write: () => Promise<number | void>,
): Promise<Event[]> {
  const feed = query.cursor();
  const events: Event[] = [];
  const next = async (): Promise<Event> => {
    const step = await feed.next();
    assert(!step.done, "the feed goes on");
    const { changeType, oldValue, newValue } = step.value;
    return [changeType, oldValue, newValue];
  };
  try {
    await rows().delete().run();
    let isOpen = false;
    const opened = next().finally(() => {
      isOpen = true;
    });
    opened.catch(() => undefined);
    for (let probe = 0; !isOpen; probe += 1) {
      expect(probe, "writes before the feed opens").to.be.below(PROBES);
      await put(watched(probe % 2 === 0 ? -1 : -2));
      await new Promise((resolve) => setTimeout(resolve, RETRY_MS));
    }
    await opened;
    await put(watched(0));
    while (!JSON.stringify((await next())[2]).includes("0")) {}
    await write();
    await rows().get("watched").delete().run();
    await put(watched(LAST));
    for (;;) {
      const event = await next();
      if (JSON.stringify(event[2] ?? null).includes(String(LAST))) {
        return events;
      }
      events.push(event);
    }
  } finally {
    await feed.return();
  }
}

async function writeBothRows() {
  await rows().insert({ _id: "other", tag: "y", n: 5 }).run();
  await rows().get("watched").replace(watched(2)).run();
  await rows().get("other").update({ n: 6 }).run();
  await rows().get("other").delete().run();
}

describe("a change feed of selected or mapped rows", function () {
  this.timeout(10_000);

  before(() => schema.createInstance(INSTANCE).run());

  after(() => schema.destroyInstance(INSTANCE).run());

  const feeds = {
    "get()": () => rows().get("watched").changes(),
    "getAll() on ids": () => rows().getAll(["watched"]).changes(),
    "getAll() on an index": () => rows().getAll("x", "tag").changes(),
    "between()": () => rows().between("tag", "x", "y").changes(),
    "filter()": () =>
      rows()
        .filter((row) => row.key("tag").ne("y"))
        .changes(),
  };

  for (const [name, feed] of Object.entries(feeds)) {
    it(`delivers the changes of the rows ${name} selects, its deletes included`, async () => {
      expect(await eventsOf(feed(), writeBothRows)).to.deep.equal([
        ["modified", stored(0), stored(2)],
        ["removed", stored(2), undefined],
      ]);
    });
  }

  it("delivers the change that takes a row out of the selection", async () => {
    const feed = rows().getAll("x", "tag").changes();

    const events = await eventsOf(feed, () =>
      rows().get("watched").replace(watched(0, "y")).run(),
    );

    expect(events).to.deep.equal([["modified", stored(0), stored(0, "y")]]);
  });

  it("delivers the value a map answers, and no other field", async () => {
    const feed = rows()
      .map((row) => ({ value: row.key("n") }))
      .changes();

    const events = await eventsOf(feed, () =>
      rows().get("watched").replace(watched(2)).run(),
    );

    expect(events).to.deep.equal([
      ["modified", { value: 0 }, { value: 2 }],
      ["removed", { value: 2 }, undefined],
    ]);
  });
});
