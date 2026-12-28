import sinon from "sinon";
import { expect } from "chai";
import { Db, ListCollectionsCursor, MongoServerError } from "mongodb";

import * as connection from "../connection";
import { BOOKKEEPING_COLLECTION } from "../implementations/database/utils";

const NAMESPACE_EXISTS_CODE = 48;
const UNAUTHORIZED_CODE = 13;
const BOOKKEEPING_INDEX = "schemaId_instanceId";

function stubEmptyCollectionListing() {
  sinon.stub(ListCollectionsCursor.prototype, "toArray").resolves([]);
}

describe("bookkeeping collection", () => {
  afterEach(() => {
    sinon.restore();
  });

  it("tolerates NamespaceExists when another process created the collection first", async () => {
    const namespaceExists = new MongoServerError({
      code: NAMESPACE_EXISTS_CODE,
      errmsg: "Collection already exists",
    });
    stubEmptyCollectionListing();
    sinon.stub(Db.prototype, "createCollection").rejects(namespaceExists);

    await connection.EnsureBookkeepingCollection();

    const collection = await connection.GetCollection(BOOKKEEPING_COLLECTION);
    const indexes = await collection.indexes();
    expect(indexes.map((index) => index.name)).to.include(BOOKKEEPING_INDEX);
  });

  it("propagates collection creation errors other than NamespaceExists", async () => {
    const failure = new MongoServerError({
      code: UNAUTHORIZED_CODE,
      errmsg: "not authorized",
    });
    stubEmptyCollectionListing();
    sinon.stub(Db.prototype, "createCollection").rejects(failure);

    let caught: unknown;
    try {
      await connection.EnsureBookkeepingCollection();
    } catch (error) {
      caught = error;
    }
    expect(caught).to.equal(failure);
  });
});
