import { expect } from "chai";
import { MongoMemoryServer } from "mongodb-memory-server-core";
import { IsDuplicateKeyError, Schema } from "@antelopejs/interface-database";
import { IsBatchNotAppliedError } from "@antelopejs/interface-database/batch";
import type { Query } from "@antelopejs/interface-database/query";

import { GetOptions } from "../config";
import { Connect } from "../connection";

interface Account {
  _id?: string;
  balance: number;
  owner?: string;
  revision?: string;
}

interface Transfer {
  _id?: string;
  amount: number;
  reference: string;
}

const schema = new Schema<{ accounts: Account; transfers: Transfer }>(
  "batches",
  {
    accounts: {
      fields: { balance: "number", owner: "string", revision: "string" },
      indexes: {},
    },
    transfers: {
      fields: { amount: "number", reference: "string" },
      indexes: { reference: { unique: true } },
    },
  },
);
const bank = schema.instance("bank");
const otherBank = schema.instance("other");
const accounts = bank.table("accounts");
const transfers = bank.table("transfers");

const OPENING_BALANCE = 1000;
const CONCURRENT_BATCHES = 8;
const SERVER_VERSION = "8.0.8";

/** Moves one unit between two accounts, and records it. */
function Move(from: string, to: string, reference: string) {
  return bank.batch([
    accounts
      .get(from)
      .update((row) => ({ balance: row.key("balance").sub(1) })),
    accounts.get(to).update((row) => ({ balance: row.key("balance").add(1) })),
    transfers.insert({ amount: 1, reference }),
  ]);
}

/** Every stored row, read back on its own after the batch. */
async function Stored() {
  const [held, moved] = await Promise.all([
    accounts.orderBy("_id").run(),
    transfers.orderBy("reference").run(),
  ]);
  return { held, moved };
}

async function Refusal(batch: PromiseLike<unknown>): Promise<Error> {
  const [settled] = await Promise.allSettled([batch]);
  if (settled.status === "rejected" && settled.reason instanceof Error) {
    return settled.reason;
  }
  return expect.fail("the batch should have been refused");
}

/** One query for each way the module writes. */
const WRITES = {
  insert: accounts.insert({ _id: "c", balance: 0 }),
  "insert, or update": accounts.insert(
    { _id: "a", balance: 0 },
    { conflict: "update" },
  ),
  "insert, or replace": accounts.insert(
    { _id: "a", balance: 0 },
    { conflict: "replace" },
  ),
  update: accounts.get("a").update({ balance: 0 }),
  "update of a page": accounts
    .orderBy("_id")
    .slice(0, 1)
    .update({ balance: 0 }),
  "update that reads another table": accounts.get("a").update((row) => ({
    balance: transfers.get("t").key("amount").default(0),
    owner: row.key("owner"),
  })),
  replace: accounts.get("a").replace({ balance: 0 }),
  "replace of several rows": accounts
    .filter((row) => row.key("balance").eq(OPENING_BALANCE))
    .replace({ balance: 0 }),
  delete: accounts.get("a").delete(),
  "delete of a page": accounts.orderBy("_id").slice(0, 1).delete(),
  "atomic update": accounts.atomicMutation("a", {
    type: "update",
    revisionField: "revision",
    expectedRevision: "a1",
    nextRevision: "a2",
    patch: { balance: 0 },
  }),
  "atomic delete": accounts.atomicMutation("a", {
    type: "deleteIfEqual",
    field: "revision",
    expectedValue: "a1",
  }),
} satisfies Record<string, Query<unknown>>;

describe("batch", function () {
  this.timeout(60_000);

  before(async () => {
    await schema.createInstance("bank").run();
  });

  beforeEach(async () => {
    await accounts.delete().run();
    await transfers.delete().run();
    await accounts
      .insert([
        { _id: "a", balance: OPENING_BALANCE, owner: "Ada", revision: "a1" },
        { _id: "b", balance: OPENING_BALANCE, owner: "Bob", revision: "b1" },
      ])
      .run();
    await transfers.insert({ _id: "t", amount: 1, reference: "taken" }).run();
  });

  after(async () => {
    await schema.destroyInstance("bank").run();
    await schema.destroyInstance("other").run();
  });

  allOrNothingCases();
  conflictCases();
  standaloneCases();
});

function allOrNothingCases() {
  it("stores every write, answers each query in order, and lets a read or a page see the writes before it", async () => {
    const results = await bank
      .batch([
        accounts.insert({ _id: "0", balance: 1 }),
        accounts.get("0").key("balance"),
        accounts.orderBy("_id").slice(0, 1).update({ balance: 2 }),
        accounts.insert(
          [
            { _id: "b", balance: 3 },
            { _id: "c", balance: 4 },
          ],
          { conflict: "update" },
        ),
        accounts.get("missing").delete(),
        accounts.orderBy("_id").key("balance"),
      ])
      .run();

    expect(results).to.deep.equal([
      ["0"],
      1,
      1,
      ["b", "c"],
      0,
      [2, OPENING_BALANCE, 3, 4],
    ]);
    const { held } = await Stored();
    expect(held.map(({ balance }) => balance)).to.deep.equal(results[5]);
  });

  it("stores none of its writes when one in the middle fails", async () => {
    const before = await Stored();

    const error = await Refusal(
      bank
        .batch([
          accounts.get("a").update({ balance: 0 }),
          accounts.insert({ _id: "c", balance: 0 }),
          transfers.insert({ amount: 1, reference: "taken" }),
          accounts.get("b").delete(),
        ])
        .run(),
    );

    expect(IsDuplicateKeyError(error) && error.index).to.equal("reference");
    expect(await Stored()).to.deep.equal(before);
  });

  for (const [way, write] of Object.entries(WRITES)) {
    it(`rolls back what it wrote, and stores it when the batch succeeds: ${way}`, async () => {
      const before = await Stored();

      const error = await Refusal(
        bank
          .batch([write, transfers.insert({ amount: 1, reference: "taken" })])
          .run(),
      );
      expect(IsDuplicateKeyError(error)).to.equal(true);
      expect(await Stored()).to.deep.equal(before);

      await bank.batch([write]).run();
      expect(await Stored()).not.to.deep.equal(before);
    });
  }
}

function conflictCases() {
  it("stores none of its writes when an atomic mutation in it does not apply", async () => {
    const before = await Stored();

    const error = await Refusal(
      bank
        .batch([
          accounts.get("b").delete(),
          accounts.atomicMutation("a", {
            type: "update",
            revisionField: "revision",
            expectedRevision: "stale",
            nextRevision: "a2",
            patch: { balance: 0 },
          }),
        ])
        .run(),
    );

    expect(IsBatchNotAppliedError(error) && error.position).to.equal(2);
    expect(await Stored()).to.deep.equal(before);
  });

  it("refuses at once a row whose _id another instance holds, instead of running the batch again", async () => {
    await otherBank.table("accounts").insert({ _id: "held", balance: 1 }).run();
    const before = await Stored();

    const error = await Refusal(
      bank
        .batch([
          accounts.get("a").update({ balance: 0 }),
          accounts.insert({ _id: "held", balance: 2 }, { conflict: "update" }),
        ])
        .run(),
    );

    expect(IsDuplicateKeyError(error) && error.index).to.equal("_id");
    expect(await Stored()).to.deep.equal(before);
  }).timeout(5_000);

  it("runs again after a write conflict, so batches that write the same rows all apply once, a guarded one included", async () => {
    const guarded = bank.batch([
      transfers.insert({ amount: 0, reference: "guarded" }),
      accounts.atomicMutation("a", {
        type: "update",
        revisionField: "revision",
        expectedRevision: "a1",
        nextRevision: "a2",
        patch: { owner: "Eve" },
      }),
    ]);

    const [[, outcome]] = await Promise.all([
      guarded.run(),
      ...Array.from({ length: CONCURRENT_BATCHES }, (_, at) =>
        (at % 2 === 0
          ? Move("a", "b", `move-${at}`)
          : Move("b", "a", `move-${at}`)
        ).run(),
      ),
    ]);

    expect(outcome).to.equal("applied");
    const { held, moved } = await Stored();
    expect(held.map(({ balance }) => balance)).to.deep.equal([
      OPENING_BALANCE,
      OPENING_BALANCE,
    ]);
    expect(moved).to.have.length(CONCURRENT_BATCHES + 2);
  });
}

function standaloneCases() {
  describe("on a standalone server", () => {
    let standalone: MongoMemoryServer;

    before(async () => {
      standalone = await MongoMemoryServer.create({
        binary: { version: SERVER_VERSION },
      });
      await Connect(standalone.getUri(), "batch_standalone");
    });

    after(async () => {
      const { url, database, options } = GetOptions();
      await Connect(url, database, options);
      await standalone.stop();
    });

    it("refuses a batch before its first query, and says what to run instead", async () => {
      const before = await Stored();

      const error = await Refusal(Move("a", "b", "new").run());

      expect(error.message)
        .to.contain("replica set")
        .and.to.contain("standalone");
      expect(await Stored()).to.deep.equal(before);
      expect(before.held).to.have.length(2);
    });
  });
}
