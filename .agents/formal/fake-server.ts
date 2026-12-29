import { MongoClient } from "mongodb";

import { SetOptions } from "../../src/config";
import { Connect } from "../../src/connection";

const URL = "mongodb://fake";
const DATABASE = "formal";

export interface FakeDbHandle<FakeCollection> {
  collection: (name: string) => FakeCollection;
}

/**
 * Points the driver at a fake database handle: `MongoClient.connect` answers a
 * client whose `db()` returns `database`, so `Connect` in `src/connection.ts`
 * runs unchanged.
 */
export async function connectFakeDatabase<FakeCollection>(
  database: FakeDbHandle<FakeCollection>,
): Promise<void> {
  const client = { db: () => database, close: async () => undefined };
  Reflect.set(MongoClient, "connect", async () => client);
  SetOptions({ url: URL, database: DATABASE });
  await Connect(URL, DATABASE);
}
