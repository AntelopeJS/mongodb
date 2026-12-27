import { expect } from "chai";
import { randomUUID } from "node:crypto";
import {
  DuplicateKeyError,
  IsDuplicateKeyError,
} from "@antelopejs/interface-database";
import {
  Schema,
  type SchemaDefinition,
} from "@antelopejs/interface-database/schema";

import * as connection from "../connection";
import { SchemaInitialized } from "../schema-initialization";
import { collectionName } from "../implementations/database/utils";

interface Member {
  _id: string;
  email: string;
  firstName: string;
  lastName: string;
  team: string;
  revision?: string;
  badge?: string;
}

interface MemberTables {
  members: Member;
}

const SCHEMA_ID = "duplicate-keys";
const SYNC_SCHEMA_ID = "duplicate-keys-sync";
const TABLE = "members";
const TENANT = "tenant-one";
const OTHER_TENANT = "tenant-two";

function membersDefinition(isEmailUnique: boolean): SchemaDefinition {
  return {
    [TABLE]: {
      fields: {},
      indexes: {
        byEmail: { fields: ["email"], unique: isEmailUnique },
        fullName: { fields: ["lastName", "firstName"], unique: true },
        team: { crossInstance: true, unique: true },
        "by badge": { fields: ["badge"], unique: true },
      },
    },
  };
}

function member(id: string, overrides: Partial<Member> = {}): Member {
  return {
    _id: id,
    email: `${id}@example.test`,
    firstName: `first-${id}`,
    lastName: `last-${id}`,
    team: `team-${id}`,
    badge: `badge-${id}`,
    ...overrides,
  };
}

async function dropMembers(schemaId: string) {
  const collection = await connection.GetCollection(
    collectionName(schemaId, TABLE),
  );
  await collection.drop().catch(() => undefined);
}

async function membersSchema(
  schemaId: string,
  definition: SchemaDefinition,
): Promise<Schema<MemberTables>> {
  const schema = new Schema<MemberTables>(schemaId, definition);
  await SchemaInitialized(schemaId);
  return schema;
}

async function expectDuplicateRefusal(
  write: PromiseLike<unknown>,
  index: string,
  fields: string[],
): Promise<void> {
  try {
    await write;
  } catch (error) {
    expectDuplicate(error, index, fields);
    return;
  }
  expect.fail("the write should have been refused");
}

function expectDuplicate(
  error: unknown,
  index: string,
  fields: string[],
): asserts error is DuplicateKeyError {
  if (!IsDuplicateKeyError(error)) {
    throw new Error("expected a DuplicateKeyError");
  }
  expect(error).to.include({ index });
  expect(error.fields).to.deep.equal(fields);
}

describe("duplicate keys", () => {
  let schema: Schema<MemberTables>;

  before(async () => {
    await dropMembers(SCHEMA_ID);
    schema = await membersSchema(SCHEMA_ID, membersDefinition(true));
  });

  const members = (tenant = TENANT) => schema.instance(tenant).table(TABLE);

  it("refuses a second row with the same _id", async () => {
    await members().insert(member("a")).run();

    await expectDuplicateRefusal(
      members()
        .insert(member("a", { email: "other@example.test" }))
        .run(),
      "_id",
      ["_id"],
    );
  });

  it("refuses a duplicate of a renamed unique index on insert", async () => {
    await members().insert(member("b")).run();

    await expectDuplicateRefusal(
      members()
        .insert(member("b2", { email: "b@example.test" }))
        .run(),
      "byEmail",
      ["email"],
    );
    expect(await members().get("b2").run()).to.equal(undefined);
  });

  it("refuses a duplicate of a compound unique index", async () => {
    await members().insert(member("c")).run();

    await expectDuplicateRefusal(
      members()
        .insert(member("c2", { lastName: "last-c", firstName: "first-c" }))
        .run(),
      "fullName",
      ["lastName", "firstName"],
    );
  });

  it("names an index whose name holds a space", async () => {
    await members().insert(member("s")).run();

    await expectDuplicateRefusal(
      members()
        .insert(member("s2", { badge: "badge-s" }))
        .run(),
      "by badge",
      ["badge"],
    );
  });

  it("refuses a duplicate inside a batch insert", async () => {
    await expectDuplicateRefusal(
      members()
        .insert([member("d"), member("d2", { email: "d@example.test" })])
        .run(),
      "byEmail",
      ["email"],
    );
  });

  it("refuses an update that would duplicate a unique key", async () => {
    await members()
      .insert([member("e"), member("f")])
      .run();

    await expectDuplicateRefusal(
      members().get("f").update({ email: "e@example.test" }).run(),
      "byEmail",
      ["email"],
    );
    expect((await members().get("f").run())?.email).to.equal("f@example.test");
  });

  it("refuses a replacement that would give two rows one unique key", async () => {
    const rows = [member("k"), member("k2")];
    await members().insert(rows).run();

    const refusal = await members()
      .getAll(["k", "k2"])
      .replace({ email: "k@example.org" })
      .run()
      .catch((error: unknown) => error);

    expect(IsDuplicateKeyError(refusal)).to.equal(true);
    const emails = rows.map((row) => row.email);
    expect(
      await members().getAll(emails, "byEmail").count().run(),
      "the row that hit the duplicate keeps its content",
    ).to.equal(1);
  });

  it("refuses an atomic mutation that would duplicate a unique key", async () => {
    await members()
      .insert([
        member("g", { revision: randomUUID() }),
        member("h", { revision: "h-1" }),
      ])
      .run();

    await expectDuplicateRefusal(
      members()
        .atomicMutation("h", {
          type: "update",
          revisionField: "revision",
          expectedRevision: "h-1",
          nextRevision: randomUUID(),
          patch: { email: "g@example.test" },
        })
        .run(),
      "byEmail",
      ["email"],
    );
  });

  it("accepts the key of another instance", async () => {
    await members().insert(member("i")).run();

    await members(OTHER_TENANT)
      .insert(member("i-other", { email: "i@example.test", team: "team-i" }))
      .run();

    expect((await members(OTHER_TENANT).get("i-other").run())?.email).to.equal(
      "i@example.test",
    );
  });
});

describe("duplicate keys: index synchronization", () => {
  before(() => dropMembers(SYNC_SCHEMA_ID));

  async function indexUniqueness(): Promise<Record<string, boolean>> {
    const collection = await connection.GetCollection(
      collectionName(SYNC_SCHEMA_ID, TABLE),
    );
    const indexes = await collection.indexes();
    return Object.fromEntries(
      indexes.map((index): [string, boolean] => [
        String(index.name),
        index.unique === true,
      ]),
    );
  }

  it("makes an existing index unique once declared so, and back", async () => {
    await membersSchema(SYNC_SCHEMA_ID, membersDefinition(false));
    expect(await indexUniqueness())
      .to.include({ byEmail__i__id: false })
      .and.not.have.property("byEmail__i");

    const schema = await membersSchema(SYNC_SCHEMA_ID, membersDefinition(true));
    expect(await indexUniqueness())
      .to.include({ byEmail__i: true })
      .and.not.have.property("byEmail__i__id");
    await schema.instance(TENANT).table(TABLE).insert(member("j")).run();
    await expectDuplicateRefusal(
      schema
        .instance(TENANT)
        .table(TABLE)
        .insert(member("j2", { email: "j@example.test" }))
        .run(),
      "byEmail",
      ["email"],
    );

    await membersSchema(SYNC_SCHEMA_ID, membersDefinition(false));
    expect(await indexUniqueness())
      .to.include({ byEmail__i__id: false })
      .and.not.have.property("byEmail__i");
  });

  it("keeps the cross-instance companion of a unique index non-unique", async () => {
    const uniqueness = await indexUniqueness();

    expect(uniqueness.team__i).to.equal(true);
    expect(uniqueness.team__id).to.equal(false);
  });
});
