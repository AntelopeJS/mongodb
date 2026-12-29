import { expect } from "chai";
import {
  type Categories,
  Profile,
  type RelationProfile,
} from "@antelopejs/interface-database-catalog";
import { AssertNoRareValue } from "@antelopejs/interface-database-catalog/testing";
import {
  type CommandStartedEvent,
  type CommandSucceededEvent,
  type Document,
  BSON,
} from "mongodb";

import { GetDatabase } from "../connection";
import {
  MeasuredCollection,
  type Source,
} from "../implementations/catalog/measures";
import { CategoriesOf } from "../implementations/catalog/profile";
import { Native } from "./erp";
import { CLIENT_DATABASE, TALLIES } from "./fixture";

const CATEGORY_LIMIT = 25;
const CATEGORY_MIN_ROWS = 5;
const TALLY_COUNTS = {
  label: Object.entries(TALLIES).map(([value, rows]) => ({ value, rows })),
};
const SAMPLE_SIZE = 50_000;
const GROUP_STAGE = '"rows":{"$sum":1}';
/** The keys of a reply that hold its documents, without the signed cluster time and its random hash. */
const REPLY_KEYS = ["cursor", "firstBatch", "nextBatch", "_id", "rows"];

/** The categories the profile answered when the fold ran in the driver, from the same documents. */
async function Reference(
  collection: string,
  field: string,
): Promise<Categories> {
  const rows = await Native(collection, [
    { $match: { [field]: { $ne: null } } },
    { $group: { _id: `$${field}`, rows: { $sum: 1 } } },
    { $sort: { rows: -1, _id: 1 } },
    { $limit: CATEGORY_LIMIT + 1 },
  ]);
  const counted = rows.map((row) => ({
    value: String(row._id),
    rows: Number(row.rows),
  }));
  return {
    values: counted
      .filter((row) => row.rows >= CATEGORY_MIN_ROWS)
      .slice(0, CATEGORY_LIMIT),
    other: counted
      .filter(
        (row, index) => row.rows < CATEGORY_MIN_ROWS || index >= CATEGORY_LIMIT,
      )
      .reduce((total, row) => total + row.rows, 0),
  };
}

/** The cursor of every reply the module's client receives to a category measure while `work` runs, as EJSON. */
async function Received<T>(
  work: () => Promise<T>,
): Promise<{ answer: T; replies: string[]; results: Document[] }> {
  const client = (await GetDatabase()).client;
  const measures = new Set<number>();
  const replies: string[] = [];
  const results: Document[] = [];
  const started = (event: CommandStartedEvent) => {
    const pipeline: unknown = event.command.pipeline;
    if (
      event.commandName === "aggregate" &&
      JSON.stringify(pipeline).includes(GROUP_STAGE)
    ) {
      measures.add(event.requestId);
    }
  };
  const succeeded = (event: CommandSucceededEvent) => {
    if (measures.has(event.requestId)) {
      replies.push(BSON.EJSON.stringify(event.reply, REPLY_KEYS));
      const serialized = BSON.EJSON.serialize(event.reply);
      delete serialized.$clusterTime;
      delete serialized.operationTime;
      results.push(serialized);
    }
  };
  client.on("commandStarted", started);
  client.on("commandSucceeded", succeeded);
  try {
    const answer = await work();
    expect(replies, "category measures received").to.not.deep.equal([]);
    return { answer, replies, results };
  } finally {
    client.off("commandStarted", started);
    client.off("commandSucceeded", succeeded);
  }
}

/** A profile that holds only the categories a category measure answered for `tallies.label`. */
function LabelProfile(categories: Categories): RelationProfile {
  return {
    relation: `${CLIENT_DATABASE}.tallies`,
    rows: { status: "error", code: "empty" },
    sample: null,
    columns: [
      {
        name: "label",
        categories: { status: "ok", value: categories },
        traits: [],
      },
    ],
    references: [],
    inbound: [],
  };
}

function ProfiledCategories(
  profile: RelationProfile,
  column: string,
): Categories | undefined {
  const categories = profile.columns.find(
    (profiled) => profiled.name === column,
  )?.categories;
  return categories?.status === "ok" ? categories.value : undefined;
}

async function Measure(
  collection: string,
  stages: Document[],
): Promise<Categories> {
  const source: Source = {
    collection: await MeasuredCollection(collection),
    stages,
    sample: null,
    estimatedRows: null,
  };
  const measured = await CategoriesOf(source, {
    $project: { v: "$label" },
  });
  expect(measured).to.include({ status: "ok" });
  return measured.status === "ok" ? measured.value : { values: [], other: 0 };
}

describe("the categories of an external MongoDB column", () => {
  for (const [collection, column] of [
    ["orders", "status"],
    ["tallies", "label"],
  ]) {
    it(`answers ${collection}.${column} as it did when the fold ran in the driver`, async () => {
      const profile = await Profile({
        relation: `${CLIENT_DATABASE}.${collection}`,
        columns: [column],
      });
      expect(ProfiledCategories(profile, column)).to.deep.equal(
        await Reference(collection, column),
      );
    });
  }

  it("names a value seen 5 times and folds those seen fewer times in the database", async () => {
    const { answer, replies, results } = await Received(() =>
      Profile({ relation: `${CLIENT_DATABASE}.tallies`, columns: ["label"] }),
    );
    expect(ProfiledCategories(answer, "label")).to.deep.equal({
      values: [
        { value: "many", rows: 20 },
        { value: "five", rows: 5 },
      ],
      other: 5,
    });
    expect(replies.join("\n")).to.include('"five"');
    AssertNoRareValue({
      profile: answer,
      results,
      counts: TALLY_COUNTS,
    });
  });

  it("folds the 26th most frequent value in the database, as it did in the driver", async () => {
    const { answer, replies } = await Received(() => Measure("ranks", []));
    expect(answer).to.deep.equal(await Reference("ranks", "label"));
    expect(answer.values.map((category) => category.value)).to.deep.equal(
      Array.from(
        { length: CATEGORY_LIMIT },
        (_, index) => `r${String(index + 1).padStart(2, "0")}`,
      ),
    );
    expect(answer.other).to.equal(6);
    const received = replies.join("\n");
    expect(received).to.include('"r25"');
    expect(received).to.not.include("r26");
    expect(received).to.not.include("r27");
  });

  it("folds a rare value of a sample in the database, as it did in the driver", async () => {
    const { answer, replies, results } = await Received(() =>
      Measure("tallies", [{ $sample: { size: SAMPLE_SIZE } }]),
    );
    expect(answer).to.deep.equal(await Reference("tallies", "label"));
    expect(replies.join("\n")).to.include('"five"');
    AssertNoRareValue({
      profile: LabelProfile(answer),
      results,
      counts: TALLY_COUNTS,
    });
  });
});
