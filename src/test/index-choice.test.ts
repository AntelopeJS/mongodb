import { expect } from "chai";
import { type Table, ValueProxy } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

import { GetCollection, GetDatabase } from "../connection";
import {
  collectionName,
  INSTANCE_FIELD,
} from "../implementations/database/utils";

interface Reading {
  _id: string;
  at: number;
  sensor: string;
  note: string;
  level: number;
}

interface Moment {
  _id: string;
  at?: Date | Date[] | number | string | null;
}

interface Visit {
  _id: string;
  reading?: string;
  place?: { reading?: string };
}

interface Tables {
  events: Reading;
  archive: Reading;
  indexed: Reading;
  lone: Reading;
  joined: Reading;
  shared: Reading;
  bare: Reading;
  tuned: Reading;
  clock: Moment;
  mixed: Moment;
  visited: Reading;
  visits: Visit;
}

interface Work {
  commands: number;
  /** The reads that ran several indexes to pick one. */
  trials: number;
  keys: number;
  documents: number;
}

type Rows = { _id: string }[];

const SCHEMA_ID = "index-choice";
const READINGS = 2000;
const OLDEST = 500;
const SENSORS = 100;
const NOTES = 40;
const LEVEL_STEP = 7919;
const GUEST = "guest";
const GUEST_READINGS = 50;
const SENSOR = "sensor-7";
const NOTE = "note-7";
const PAGE = 20;
/** The keys one query reads beside those of its rows: the end of each range, and the look at the table. */
const EXTRA_KEYS = 5;

const table = { fields: {}, indexes: { at: {}, sensor: {} } };
const schema = new Schema<Tables>(SCHEMA_ID, {
  events: table,
  archive: {
    fields: {},
    indexes: { at: { crossInstance: true }, sensor: {} },
  },
  indexed: table,
  lone: table,
  joined: table,
  shared: table,
  bare: table,
  tuned: table,
  clock: { fields: {}, indexes: { at: {} } },
  mixed: { fields: {}, indexes: { at: {} } },
  visited: table,
  visits: { fields: {}, indexes: {} },
});

function readings(count: number, owner: string): Reading[] {
  return Array.from({ length: count }, (_, position) => ({
    _id: `${owner}-${String(position).padStart(5, "0")}`,
    at: position,
    sensor: `sensor-${position % SENSORS}`,
    note: `note-${position % NOTES}`,
    level: (position * LEVEL_STEP) % READINGS,
  }));
}

const own = readings(READINGS, "own");
const guests = readings(GUEST_READINGS, GUEST);
const oldestIds = ids(own.slice(0, OLDEST));

function ids(rows: Rows): string[] {
  return rows.map((row) => row._id);
}

function idsWithNote(rows: Reading[]): string[] {
  return ids(rows.filter((reading) => reading.note === NOTE));
}

type ReadingTable = Exclude<keyof Tables, "clock" | "mixed" | "visits">;

function Readings(name: ReadingTable, instance?: string): Table<Reading> {
  return schema.instance(instance).table(name);
}

function withNote(rows: Table<Reading>) {
  return rows.filter((row) => row.key("note").eq(NOTE));
}

/** Runs `query`, and sums what the profiler of MongoDB says its commands read of the table. */
async function profile<Answer>(
  name: keyof Tables,
  query: { run(): PromiseLike<Answer> },
): Promise<{ answer: Answer; work: Work }> {
  const db = await GetDatabase();
  const log = db.collection("system.profile");
  await log.drop();
  await db.command({ profile: 2 });
  const answer = await query.run();
  await db.command({ profile: 0 });
  const ns = `${db.databaseName}.${collectionName(SCHEMA_ID, name)}`;
  const commands = await log.find({ ns }).toArray();
  const work = { commands: commands.length, trials: 0, keys: 0, documents: 0 };
  for (const command of commands) {
    const isTrial =
      "aggregate" in command.command && command.fromMultiPlanner === true;
    work.trials += isTrial ? 1 : 0;
    work.keys += Number(command.keysExamined ?? 0);
    work.documents += Number(command.docsExamined ?? 0);
  }
  return { answer, work };
}

describe("index choice of a list of ids that come first in every index", () => {
  const oldest = () => Readings("events").getAll(oldestIds);
  const page = () => Readings("events").orderBy("at").slice(0, OLDEST);

  beforeEach(async () => {
    await Readings("events").delete().run();
    await Readings("events").insert(own).run();
  });

  it("reads only the keys of the list, sorted or row by row", async () => {
    const rowByRow = {
      run: async () => {
        const rows: Reading[] = [];
        for await (const row of oldest()) {
          rows.push(row);
        }
        return rows;
      },
    };
    for (const query of [oldest(), oldest().orderBy("at"), rowByRow]) {
      const { answer, work } = await profile("events", query);

      expect(ids(answer)).to.deep.equal(oldestIds);
      expect(work.keys).to.be.at.most(OLDEST + EXTRA_KEYS);
    }
  });

  it("counts, changes and deletes through the keys of the list", async () => {
    for (const query of [
      oldest().count(),
      oldest().update({ level: -1 }),
      oldest().delete(),
    ]) {
      const { answer, work } = await profile("events", query);

      expect(answer).to.equal(OLDEST);
      expect(work.keys).to.be.at.most(OLDEST + EXTRA_KEYS);
    }
    expect(await Readings("events").count().run()).to.equal(READINGS - OLDEST);
  });

  it("deletes a page through its ids", async () => {
    const { answer, work } = await profile("events", page().delete());

    expect(answer).to.equal(OLDEST);
    expect(work.keys).to.be.at.most(2 * (OLDEST + EXTRA_KEYS));
  });
});

describe("index choice of a list of ids nested in another query", () => {
  const archive = (instance?: string) => Readings("archive", instance);

  before(async () => {
    await archive().insert(own).run();
    await archive(GUEST).insert(guests).run();
  });

  it("reads only the keys of the list in a union, sorted or not", async () => {
    const oldest = archive().getAll(oldestIds);
    for (const list of [oldest, oldest.orderBy("at")]) {
      const { answer, work } = await profile(
        "archive",
        archive(GUEST).union(list),
      );

      expect(ids(answer)).to.deep.equal([...ids(guests), ...oldestIds]);
      expect(work.keys).to.be.at.most(GUEST_READINGS + OLDEST + EXTRA_KEYS);
    }
  });

  it("reads only the keys of the list in a subquery", async () => {
    const list = archive().getAll(oldestIds);
    const { answer, work } = await profile(
      "archive",
      archive(GUEST)
        .getAll([guests[0]._id])
        .map(() => ({ listed: list.count() })),
    );

    expect(answer).to.deep.equal([{ listed: OLDEST }]);
    expect(work.keys).to.be.at.most(OLDEST + EXTRA_KEYS);
  });

  it("answers no row of another instance, and none for an empty list", async () => {
    const both = [oldestIds[0], guests[0]._id];
    const fromOwn = archive(GUEST).getAll([]).union(archive().getAll(both));
    const fromGuest = archive().getAll([]).union(archive(GUEST).getAll(both));
    const none = archive(GUEST).getAll([]).union(archive().getAll([]));

    expect(ids(await fromOwn.run())).to.deep.equal([oldestIds[0]]);
    expect(ids(await fromGuest.run())).to.deep.equal([guests[0]._id]);
    expect(await none.run()).to.deep.equal([]);
  });
});

describe("index choice of a search on a field that no index holds", () => {
  before(async () => {
    const tuned = await GetCollection(collectionName(SCHEMA_ID, "tuned"));
    await Readings("tuned").insert(own).run();
    await tuned.createIndex({ [INSTANCE_FIELD]: 1, note: 1 });
    await Readings("indexed").insert(own).run();
    await Readings("lone").insert(own).run();
    await Readings("joined").insert(own).run();
    await Readings("shared").insert(own).run();
    await Readings("shared", GUEST).insert(guests).run();
    await Readings("bare").insert(own).run();
    await Readings("bare", GUEST).insert(guests).run();
  });

  it("scans a table that one instance fills", async () => {
    const search = await profile("lone", withNote(Readings("lone")));
    const sort = await profile(
      "lone",
      Readings("lone").orderBy("level").slice(0, PAGE),
    );

    expect(ids(search.answer)).to.have.members(idsWithNote(own));
    expect(sort.answer.map((row) => row.level)).to.deep.equal(
      Array.from({ length: PAGE }, (_, level) => level),
    );
    for (const { work } of [search, sort]) {
      expect(work.documents).to.equal(READINGS);
      expect(work.keys).to.be.at.most(EXTRA_KEYS);
    }
  });

  it("reads only the rows of its instance in a table that several share", async () => {
    const { answer, work } = await profile(
      "shared",
      withNote(Readings("shared", GUEST)),
    );

    expect(ids(answer)).to.have.members(idsWithNote(guests));
    expect(work.documents).to.equal(GUEST_READINGS);
  });

  it("tries no index in a table that several share", async () => {
    const search = await profile("shared", withNote(Readings("shared")));
    const sort = await profile(
      "shared",
      Readings("shared").orderBy("level").slice(0, PAGE),
    );

    expect(ids(search.answer)).to.have.members(idsWithNote(own));
    expect(sort.answer.map((row) => row.level)).to.deep.equal(
      Array.from({ length: PAGE }, (_, level) => level),
    );
    expect(search.work).to.include({ trials: 0, documents: READINGS });
    expect(sort.work).to.include({ trials: 0, documents: READINGS });
  });

  it("answers after someone drops the index of the instances", async () => {
    const collection = await GetCollection(collectionName(SCHEMA_ID, "bare"));
    const search = () => withNote(Readings("bare", GUEST));
    const before = await search().run();
    await collection.dropIndex(INSTANCE_FIELD);
    const after = await search().run();
    await collection.createIndex(
      { [INSTANCE_FIELD]: 1 },
      { name: INSTANCE_FIELD },
    );
    await search().run();
    await collection.dropIndex(INSTANCE_FIELD);
    const rowByRow: Reading[] = [];
    for await (const row of search()) {
      rowByRow.push(row);
    }

    for (const rows of [before, after, rowByRow]) {
      expect(ids(rows)).to.have.members(idsWithNote(guests));
    }
  });

  it("answers the rows of its instance after another one joins the table", async () => {
    const alone = await withNote(Readings("joined")).run();
    await Readings("joined", GUEST).insert(guests).run();
    const together = await withNote(Readings("joined")).run();
    const guest = await profile("joined", withNote(Readings("joined", GUEST)));

    expect(ids(alone)).to.have.members(idsWithNote(own));
    expect(ids(together)).to.have.members(idsWithNote(own));
    expect(ids(guest.answer)).to.have.members(idsWithNote(guests));
    expect(guest.work.documents).to.equal(GUEST_READINGS);
  });

  it("keeps the index on another field that it filters or sorts on", async () => {
    const filtered = await profile(
      "indexed",
      withNote(Readings("indexed")).filter((row) =>
        row.key("sensor").eq(SENSOR),
      ),
    );
    const sorted = await profile(
      "indexed",
      withNote(Readings("indexed")).orderBy("at").slice(0, 1),
    );

    expect(ids(filtered.answer)).to.have.members(
      idsWithNote(own.filter((reading) => reading.sensor === SENSOR)),
    );
    expect(filtered.work).to.include({
      commands: 1,
      documents: READINGS / SENSORS,
    });
    expect(ids(sorted.answer)).to.deep.equal(idsWithNote(own).slice(0, 1));
    expect(sorted.work.commands).to.equal(1);
    expect(sorted.work.documents).to.be.at.most(NOTES);
  });

  it("keeps an index that the schema does not declare", async () => {
    const { answer, work } = await profile(
      "tuned",
      withNote(Readings("tuned")),
    );

    expect(ids(answer)).to.have.members(idsWithNote(own));
    expect(work.documents).to.equal(READINGS / NOTES);
  });
});

describe("index choice of a join on a key that some rows lack", () => {
  const NO_NOTE = "none";
  const visits = () => schema.instance().table("visits").orderBy("_id");
  const visited = () => schema.instance().table("visited");

  before(async () => {
    await visited().insert(own).run();
    await schema
      .instance()
      .table("visits")
      .insert([
        { _id: "a", reading: own[7]._id, place: { reading: own[8]._id } },
        { _id: "b" },
        { _id: "c", place: {} },
      ])
      .run();
  });

  it("reads the joined rows alone in a map, whether the key is a field or nested", async () => {
    const byField = visits().map((visit) =>
      visited().get(visit.key("reading")).key("note", NO_NOTE),
    );
    const byNested = visits().map((visit) =>
      visited().get(visit.key("place").key("reading")).key("note", NO_NOTE),
    );
    for (const [query, note] of [
      [byField, own[7].note],
      [byNested, own[8].note],
    ] as const) {
      const { answer, work } = await profile("visits", query);

      expect(answer).to.deep.equal([note, NO_NOTE, NO_NOTE]);
      expect(work.documents).to.be.at.most(2 * answer.length);
    }
  });

  it("reads the joined rows alone in a filter", async () => {
    const { answer, work } = await profile(
      "visits",
      visits().filter((visit) =>
        ValueProxy.constant(NO_NOTE).eq(
          visited().get(visit.key("reading")).key("note", NO_NOTE),
        ),
      ),
    );

    expect(ids(answer)).to.deep.equal(["b", "c"]);
    expect(work.documents).to.be.at.most(6);
  });
});

describe("index choice of a range between constant bounds", () => {
  const LOW = 50;
  const HIGH = 150;
  const OWN_MOMENTS = 200;
  const GUEST_MOMENTS = 120;
  const at = (second: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, second));
  const moments = (count: number, owner: string): Moment[] =>
    Array.from({ length: count }, (_, second) => ({
      _id: `${owner}-${second}`,
      at: at(second),
    }));
  const clock = (instance?: string) => schema.instance(instance).table("clock");
  const mixed = () => schema.instance().table("mixed");

  before(async () => {
    await clock().insert(moments(OWN_MOMENTS, "own")).run();
    await clock(GUEST).insert(moments(GUEST_MOMENTS, GUEST)).run();
    await mixed()
      .insert([
        { _id: "before", at: at(LOW - 1) },
        { _id: "low", at: at(LOW) },
        { _id: "inside", at: at(LOW + 1) },
        { _id: "high", at: at(HIGH) },
        { _id: "list-around", at: [at(LOW - 1), at(HIGH + 1)] },
        { _id: "list-inside", at: [at(LOW + 1)] },
        { _id: "number", at: LOW + 1 },
        { _id: "text", at: "2026" },
        { _id: "null", at: null },
        { _id: "missing" },
      ])
      .run();
  });

  it("counts the rows of each instance on the index alone", async () => {
    const cases: [string | undefined, number][] = [
      [undefined, HIGH - LOW],
      [GUEST, GUEST_MOMENTS - LOW],
    ];
    for (const [instance, expected] of cases) {
      const { answer, work } = await profile(
        "clock",
        clock(instance).between("at", at(LOW), at(HIGH)).count(),
      );

      expect(answer).to.equal(expected);
      expect(work.documents).to.equal(0);
      expect(work.keys).to.be.at.most(expected + EXTRA_KEYS);
    }
  });

  it("leaves out a list that holds a value of the range", async () => {
    const range = () => mixed().between("at", at(LOW), at(HIGH));

    expect(ids(await range().run())).to.have.members(["low", "inside"]);
    expect(await range().count().run()).to.equal(2);
  });

  it("spans every type that sorts between bounds of two types", async () => {
    const range = () => mixed().between("at", LOW, at(LOW));
    const expected = ["before", "list-around", "list-inside", "number", "text"];

    expect(ids(await range().run())).to.have.members(expected);
    expect(await range().count().run()).to.equal(expected.length);
  });
});
