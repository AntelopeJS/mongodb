import { expect } from "chai";
import {
  type Collection,
  type CommandStartedEvent,
  type MongoClient,
  ObjectId,
} from "mongodb";
import { Schema } from "@antelopejs/interface-database/schema";

import { GetOptions } from "../config";
import { Connect, GetDatabase } from "../connection";
import { isDocument } from "../implementations/database/utils";
import { type ErpTables, RegisterErp } from "./erp";
import { AdminClient, CLIENT_DATABASE } from "./fixture";

const PARCELS = "parcels";
const PARCEL_COUNT = 15_000;

/** Long enough that the keys of every parcel pass the 16 MB one command holds. */
const PARCEL_KEY_LENGTH = 1200;

let admin: MongoClient;

function Native(collection: string): Collection {
  return admin.db(CLIENT_DATABASE).collection(collection);
}

describe("an external write behind a slice", () => {
  const ids = Array.from({ length: 3 }, () => new ObjectId());
  let erp: Schema<ErpTables>;

  function FirstDrafts() {
    return erp
      .instance()
      .table("orders")
      .getAll(ids.map((id) => id.toHexString()))
      .filter((row) => row.key("status").eq("draft"))
      .orderBy("orderedAt")
      .slice(0, 2);
  }

  function Statuses(): Promise<string[]> {
    return Native("orders")
      .find({ _id: { $in: ids } })
      .sort({ orderedAt: 1 })
      .map((row) => String(row.status))
      .toArray();
  }

  async function RunWhilePaid(
    command: "delete" | "update",
    write: () => Promise<number>,
  ): Promise<number> {
    const { client } = await GetDatabase();
    const session = admin.startSession();
    session.startTransaction();
    await Native("orders").updateOne(
      { _id: ids[0] },
      { $set: { status: "paid" } },
      { session },
    );
    const sent = new Promise<void>((resolve) => {
      client.on("commandStarted", function started({ commandName }) {
        if (commandName === command) {
          client.off("commandStarted", started);
          resolve();
        }
      });
    });
    const written = write();
    await Promise.race([sent, written]);
    await session.commitTransaction();
    await session.endSession();
    return written;
  }

  before(async () => {
    erp = await RegisterErp();
    admin = await AdminClient();
  });

  after(() => admin.close());

  beforeEach(() =>
    Native("orders").insertMany(
      ids.map((_id, day) => ({
        _id,
        status: "draft",
        orderedAt: new Date(Date.UTC(2026, 0, 1 + day)),
      })),
    ),
  );

  afterEach(async () => {
    await Native("orders").deleteMany({ _id: { $in: ids } });
  });

  it("deletes no row that stopped matching since the slice was read", async () => {
    const deleted = await RunWhilePaid("delete", () =>
      FirstDrafts().delete().run(),
    );
    expect(deleted).to.equal(1);
    expect(await Statuses()).to.deep.equal(["paid", "draft"]);
  });

  it("updates no row that stopped matching since the slice was read", async () => {
    const updated = await RunWhilePaid("update", () =>
      FirstDrafts().update({ status: "cancelled" }).run(),
    );
    expect(updated).to.equal(1);
    expect(await Statuses()).to.deep.equal(["paid", "cancelled", "draft"]);
  });

  it("reads the rows to write from the primary, whatever the URL prefers", async () => {
    const { url, database, options } = GetOptions();
    const secondaryUrl = new URL(url);
    secondaryUrl.searchParams.set("readPreference", "secondaryPreferred");
    await Connect(secondaryUrl.toString(), database, options);
    const preferences: unknown[] = [];
    const record = ({ command, commandName }: CommandStartedEvent) => {
      if (commandName === "aggregate") {
        const preference: unknown = command.$readPreference;
        preferences.push(isDocument(preference) ? preference.mode : "primary");
      }
    };
    const { client } = await GetDatabase();
    client.on("commandStarted", record);
    try {
      const refusal: unknown = await FirstDrafts()
        .update({ customerId: "not-hex" })
        .run()
        .catch((error: unknown) => error);
      expect(refusal).to.have.property("kind", "invalid");
    } finally {
      await Connect(url, database, options);
    }
    expect(preferences).to.deep.equal(["primary", "primary"]);
  });
});

describe("an external write on more keys than one command holds", () => {
  before(async () => {
    admin = await AdminClient();
    await admin
      .db(CLIENT_DATABASE)
      .collection<{ _id: string; label: string }>(PARCELS)
      .insertMany(
        Array.from({ length: PARCEL_COUNT }, (_, index) => ({
          _id: String(index).padStart(PARCEL_KEY_LENGTH, "0"),
          label: `parcel ${index}`,
        })),
      );
  });

  after(async () => {
    await Native(PARCELS).drop();
    await admin.close();
  });

  it("updates then deletes each of them", async () => {
    const schema = new Schema("external_parcels", {
      [PARCELS]: { fields: { _id: "string", label: "string" }, indexes: {} },
    });
    const parcels = schema
      .instance()
      .table(PARCELS)
      .filter((row) => row.key("label").match("^parcel"));
    const updated = await parcels.update({ label: "parcel moved" }).run();
    expect(updated).to.equal(PARCEL_COUNT);
    expect(await parcels.delete().run()).to.equal(PARCEL_COUNT);
    expect(await Native(PARCELS).countDocuments()).to.equal(0);
  }).timeout(60_000);
});
