import sinon from "sinon";
import { expect } from "chai";
import { Collection, MongoServerError } from "mongodb";
import { internal as mongoInternal } from "@antelopejs/interface-mongodb";

import * as connection from "../connection";
import { BOOKKEEPING_COLLECTION } from "../implementations/database/utils";
import {
  AllowSchemaInitializations,
  DrainSchemaInitializations,
} from "../schema-initialization";
import { getConnectionUrl } from "./schema-initialization-helpers";

const UNAUTHORIZED_CODE = 13;
const BOOKKEEPING_INDEX = "schemaId_instanceId";

describe("bookkeeping collection", () => {
  afterEach(() => {
    sinon.restore();
  });

  it("propagates index creation errors from EnsureBookkeepingCollection", async () => {
    const failure = new MongoServerError({
      code: UNAUTHORIZED_CODE,
      errmsg: "not authorized",
    });
    sinon.stub(Collection.prototype, "createIndex").rejects(failure);

    const caught = await connection
      .EnsureBookkeepingCollection()
      .catch((error: unknown) => error);
    expect(caught).to.equal(failure);
  });

  it("creates the bookkeeping collection and unique index when missing, and succeeds when called again", async () => {
    const db = await connection.GetDatabase();
    await db
      .collection(BOOKKEEPING_COLLECTION)
      .drop()
      .catch(() => undefined);

    await Promise.all([
      connection.EnsureBookkeepingCollection(),
      connection.EnsureBookkeepingCollection(),
    ]);

    const indexes = await db.collection(BOOKKEEPING_COLLECTION).indexes();
    const bookkeepingIndex = indexes.find(
      (index) => index.name === BOOKKEEPING_INDEX,
    );
    expect(bookkeepingIndex?.unique).to.equal(true);
    expect(bookkeepingIndex?.key).to.deep.equal({ schemaId: 1, instanceId: 1 });
  });

  it("rejects GetDatabase when disconnected and resolves again after Connect", async () => {
    await DrainSchemaInitializations();
    const client = await mongoInternal.client;
    const url = getConnectionUrl(client);
    const database = connection.GetConfiguredDatabaseName();
    try {
      await connection.Disconnect();
      const caught = await connection
        .GetDatabase()
        .catch((error: unknown) => error);
      expect(caught)
        .to.be.instanceOf(Error)
        .with.property("message")
        .that.includes("MongoDB adapter is not connected");
    } finally {
      await connection.Connect(url, database, { monitorCommands: true });
      AllowSchemaInitializations();
    }
    const db = await connection.GetDatabase();
    expect(db.databaseName).to.equal(database);
  });
});
