import { randomUUID } from "node:crypto";
import { expect } from "chai";
import { Binary, type Document, UUID } from "mongodb";
import { Schema } from "@antelopejs/interface-database/schema";
import type { ValueProxy } from "@antelopejs/interface-database";

import { SchemaInitialized } from "../schema-initialization";
import { AdminClient, CLIENT_DATABASE } from "./fixture";

interface Visit {
  _id: string;
  name: string;
  owner: string | null;
}

interface Owner {
  _id: string;
  label: string;
}

const ID = (n: number) => `0b7c6d1e-0000-4000-8000-00000000000${n}`;
const VISITS = "uuid_visits";
const TEXT_OWNERS = "uuid_text_owners";
const OWNERS = "uuid_owners";

/** Four visits with UUID keys. Three owners are UUIDs, one of them twice, and one is a binary that is no UUID. */
const STORED = {
  [VISITS]: [
    { _id: new UUID(ID(1)), name: "visit a", owner: new UUID(ID(5)) },
    { _id: new UUID(ID(2)), name: "visit b", owner: new UUID(ID(6)) },
    { _id: new UUID(ID(3)), name: "visit c", owner: new UUID(ID(5)) },
    {
      _id: new UUID(ID(4)),
      name: "other",
      owner: new Binary(Buffer.from([1])),
    },
  ],
  [TEXT_OWNERS]: [
    { _id: ID(5), label: "five" },
    { _id: ID(7), label: "seven" },
  ],
  [OWNERS]: [
    { _id: new UUID(ID(5)), label: "five" },
    { _id: new UUID(ID(7)), label: "seven" },
  ],
} satisfies Record<string, Document[]>;

let schema: Schema<{
  [VISITS]: Visit;
  [TEXT_OWNERS]: Owner;
  [OWNERS]: Owner;
}>;

const visits = () => schema.instance().table(VISITS);
const textOwners = () => schema.instance().table(TEXT_OWNERS);
const owners = () => schema.instance().table(OWNERS);

async function namesWhere(
  predicate: (row: ValueProxy<Visit>) => ValueProxy<boolean>,
): Promise<string[]> {
  const rows = await visits().filter(predicate).run();
  return rows.map((row) => row.name.slice(-1)).sort();
}

function seedVisits() {
  before(async () => {
    const admin = await AdminClient();
    for (const [name, documents] of Object.entries(STORED)) {
      await admin
        .db(CLIENT_DATABASE)
        .collection<{ _id: UUID | string }>(name)
        .insertMany(documents);
    }
    await admin.close();
    const id = `uuid_${randomUUID().replaceAll("-", "")}`;
    const owner = { fields: { _id: "string", label: "string" }, indexes: {} };
    schema = new Schema(id, {
      [VISITS]: {
        fields: { _id: "string", name: "string", owner: "string" },
        indexes: { owner: {} },
      },
      [TEXT_OWNERS]: owner,
      [OWNERS]: owner,
    });
    await SchemaInitialized(id);
  });

  after(async () => {
    const admin = await AdminClient();
    for (const name of Object.keys(STORED)) {
      await admin.db(CLIENT_DATABASE).collection(name).drop();
    }
    await admin.close();
  });
}

describe("a string field that holds UUIDs, in an external collection", () => {
  seedVisits();

  it("compares the text it reads as, alone and beside another test", async () => {
    const five = (row: ValueProxy<Visit>) => row.key("owner").eq(ID(5));
    expect(await namesWhere(five)).to.deep.equal(["a", "c"]);
    expect(
      await namesWhere((row) => five(row).and(row.key("name").match("visit"))),
    ).to.deep.equal(["a", "c"]);
    expect(
      await namesWhere((row) => five(row).or(row.key("name").eq("visit b"))),
    ).to.deep.equal(["a", "b", "c"]);
    expect(
      await namesWhere((row) => row.key("owner").match("0006$")),
    ).to.deep.equal(["b"]);
  });

  it("orders among texts, not after them", async () => {
    expect(await namesWhere((row) => row.key("owner").gt("zzz"))).to.deep.equal(
      [],
    );
    expect(await namesWhere((row) => row.key("owner").ge(ID(6)))).to.deep.equal(
      ["b"],
    );
    const between = await visits().between("owner", ID(5), ID(6)).run();
    expect(between.map((row) => row.name).sort()).to.deep.equal([
      "visit a",
      "visit c",
    ]);
  });

  it("answers getAll behind a filter, and texts to the stages that read it", async () => {
    const named = () => visits().filter((row) => row.key("name").match("i"));
    const all = await named().getAll(ID(6), "owner").run();
    expect(all.map((row) => row.name)).to.deep.equal(["visit b"]);
    const texts = await visits()
      .orderBy("_id")
      .map((row) => row.key("owner").default("none").upcase())
      .run();
    expect(texts).to.deep.equal([
      ID(5).toUpperCase(),
      ID(6).toUpperCase(),
      ID(5).toUpperCase(),
      "NONE",
    ]);
  });

  it("joins and looks up a string _id, and a UUID one", async () => {
    for (const [name, table] of Object.entries({ textOwners, owners })) {
      const joined = await visits()
        .joinInner(
          table(),
          (visit, owner) => visit.key("owner").eq(owner.key("_id")),
          (visit, owner) => ({
            visit: visit.key("name"),
            owner: owner.key("label"),
          }),
        )
        .run();
      expect(joined, name).to.have.deep.members([
        { visit: "visit a", owner: "five" },
        { visit: "visit c", owner: "five" },
      ]);
      const looked = await visits()
        .orderBy("_id")
        .lookup(table(), "owner", "_id")
        .run();
      expect(looked, name).to.have.length(4);
      expect(looked[0].owner, name).to.deep.equal({
        _id: ID(5),
        label: "five",
      });
      expect(looked[1].owner ?? null, name).to.equal(null);
    }
  });
});

describe("a UUID key of an external collection", () => {
  seedVisits();

  it("compares the text it reads as behind another filter", async () => {
    const named = () =>
      visits().filter((row) => row.key("name").match("visit"));
    const two = await named()
      .filter((row) => row.key("_id").eq(ID(2)))
      .run();
    expect(two).to.deep.equal([{ _id: ID(2), name: "visit b", owner: ID(6) }]);
    const tail = await named()
      .filter((row) => row.key("_id").match("0003$"))
      .run();
    expect(tail.map((row) => row.name)).to.deep.equal(["visit c"]);
  });

  it("reads a row by a key computed on the server", async () => {
    const found = await visits()
      .orderBy("_id")
      .map((row) => owners().get(row.key("owner")).key("label", "none"))
      .run();
    expect(found).to.deep.equal(["five", "none", "five", "none"]);
  });
});
