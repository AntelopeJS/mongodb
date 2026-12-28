import { expect } from "chai";
import { type Selection, ValueProxy } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

import { GetDatabase } from "../connection";
import { collectionName } from "../implementations/database/utils";

interface Reading {
  _id: string;
  at: number;
  sensor: string;
  note: string;
}

interface Label {
  _id: string;
  text?: string | string[] | null;
}

interface Tables {
  readings: Reading;
  labels: Label;
}

const SCHEMA_ID = "filter-bounds";
const READINGS = 2000;
const SENSORS = 100;
const NOTES = 40;
const LISTED = 500;
const SENSOR = "sensor-7";
const NOTE = "note-7";

const schema = new Schema<Tables>(SCHEMA_ID, {
  readings: { fields: {}, indexes: { at: {}, sensor: {} } },
  labels: { fields: {}, indexes: { text: {} } },
});
const readings = () => schema.instance().table("readings");
const labels = () => schema.instance().table("labels");

const stored: Reading[] = Array.from({ length: READINGS }, (_, position) => ({
  _id: String(position).padStart(5, "0"),
  at: position,
  sensor: `sensor-${position % SENSORS}`,
  note: `note-${position % NOTES}`,
}));

function ids(rows: { _id: string }[]): string[] {
  return rows.map((row) => row._id);
}

function constants(keys: string[]) {
  return keys.map((key) => ValueProxy.constant(key));
}

/** Runs `query`, and sums the documents the profiler of MongoDB says it read. */
async function profile(query: Selection<Reading>) {
  const db = await GetDatabase();
  const log = db.collection("system.profile");
  await log.drop();
  await db.command({ profile: 2 });
  const answer = await query.run();
  await db.command({ profile: 0 });
  const ns = `${db.databaseName}.${collectionName(SCHEMA_ID, "readings")}`;
  let documents = 0;
  for (const command of await log.find({ ns }).toArray()) {
    documents += Number(command.docsExamined ?? 0);
  }
  return { answer, documents };
}

describe("filter that compares each row by an expression", () => {
  before(async () => {
    await readings().insert(stored).run();
    await labels()
      .insert([
        { _id: "red", text: "red" },
        { _id: "reddish", text: "reddish" },
        { _id: "rust", text: "rust" },
        { _id: "list", text: ["red"] },
        { _id: "null", text: null },
        { _id: "missing" },
      ])
      .run();
  });

  it("reads only the rows that a constant list, a prefix or a default selects", async () => {
    const pair = [SENSOR, "sensor-8"];
    const inPair = (row: Reading) => pair.includes(row.sensor);
    const cases: [Selection<Reading>, Reading[]][] = [
      [
        readings().filter((row) =>
          ValueProxy.constant(pair).includes(row.key("sensor")),
        ),
        stored.filter(inPair),
      ],
      [
        readings().filter((row) => row.key("sensor").match("^sensor-7")),
        stored.filter((row) => row.sensor.startsWith(SENSOR)),
      ],
      [
        readings().filter((row) => row.key("sensor", "none").eq(SENSOR)),
        stored.filter((row) => row.sensor === SENSOR),
      ],
      [readings().getAll(constants(pair), "sensor"), stored.filter(inPair)],
      [
        readings().getAll(constants(ids(stored.slice(0, LISTED)))),
        stored.slice(0, LISTED),
      ],
    ];
    for (const [query, expected] of cases) {
      const { answer, documents } = await profile(query);

      expect(ids(answer)).to.have.members(ids(expected));
      expect(documents).to.equal(expected.length);
    }
  });

  it("reads only the rows of a constant list beside another condition", async () => {
    const pair = ValueProxy.constant([SENSOR, "sensor-8"]);
    const { answer, documents } = await profile(
      readings().filter((row) =>
        pair.includes(row.key("sensor")).and(row.key("note").eq(NOTE)),
      ),
    );

    expect(ids(answer)).to.have.members(
      ids(stored.filter((row) => row.sensor === SENSOR && row.note === NOTE)),
    );
    expect(documents).to.equal((2 * READINGS) / SENSORS);
  });

  it("leaves out a list that holds the value, and keeps each row a default stands for", async () => {
    const colors = ValueProxy.constant(["red", "blue"]);
    const inList = labels().filter((row) =>
      colors.includes(row.key("text").cast<string>()),
    );
    const matching = (pattern: string) =>
      labels().filter((row) => row.key("text").cast<string>().match(pattern));
    const byDefault = labels().filter((row) =>
      row.key("text", "red").eq("red"),
    );

    for (const [query, expected] of [
      [inList, ["red"]],
      [matching("^red"), ["red", "reddish"]],
      [matching("^rusty?"), ["rust"]],
      [matching("^red|^rust"), ["red", "reddish", "rust"]],
      [byDefault, ["red", "null", "missing"]],
    ] as const) {
      expect(ids(await query.run())).to.have.members(expected);
      expect(await query.count().run()).to.equal(expected.length);
    }
  });
});
