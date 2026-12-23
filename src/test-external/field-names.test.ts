import type { Collection } from "mongodb";
import { Schema } from "@antelopejs/interface-database/schema";

import { SchemaInitialized } from "../schema-initialization";
import {
  FieldNameCases,
  PRICED_ROWS,
  PRICED_TABLE,
  type PricedRow,
} from "../test/field-name-cases";
import { AdminClient, CLIENT_DATABASE } from "./fixture";

const SCHEMA_ID = "erp_priced";
const COLLECTION = "priced";

let schema: Schema<{ priced: PricedRow }>;

async function OnCollection(
  run: (collection: Collection<PricedRow>) => Promise<void>,
) {
  const admin = await AdminClient();
  try {
    await run(admin.db(CLIENT_DATABASE).collection<PricedRow>(COLLECTION));
  } finally {
    await admin.close();
  }
}

describe("a record with a field name such as $price, on an external collection", () => {
  before(async () => {
    await OnCollection(async (collection) => {
      await collection.insertMany(PRICED_ROWS);
      await collection.createIndex({ cost: 1 });
      await collection.createIndex({ kind: 1, cost: 1 });
    });
    schema = new Schema(SCHEMA_ID, { [COLLECTION]: PRICED_TABLE });
    await SchemaInitialized(SCHEMA_ID);
  });

  after(() =>
    OnCollection(async (collection) => {
      await collection.drop();
    }),
  );

  FieldNameCases(() => schema.instance().table(COLLECTION));
});
