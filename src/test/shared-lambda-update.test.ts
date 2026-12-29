import { expect } from "chai";
import { Schema } from "@antelopejs/interface-database/schema";

interface TaggedRecord {
  _id: string;
  tags: string[];
  kept?: string[];
  keptCopy?: string[];
}

interface TaggedTables {
  records: TaggedRecord;
}

const SCHEMA_ID = "shared-lambda-update";
const TABLE = "records";
const TENANT = "tenant-one";
const RECORD_ID = "record-one";

const schema = new Schema<TaggedTables>(SCHEMA_ID, {
  [TABLE]: { fields: {}, indexes: {} },
});

function table() {
  return schema.instance(TENANT).table(TABLE);
}

describe("update reusing one list-function expression in two fields", () => {
  beforeEach(async () => {
    await table().delete().run();
    await table()
      .insert({ _id: RECORD_ID, tags: ["a", "b", "c"] })
      .run();
  });

  it("writes a shared filter lambda to both fields", async () => {
    await table()
      .get(RECORD_ID)
      .update((row) => {
        const kept = row.key("tags").filter((tag) => tag.ne("b"));
        return { kept, keptCopy: kept };
      })
      .run();

    const stored = await table().get(RECORD_ID).run();
    expect(stored).to.deep.include({ kept: ["a", "c"], keptCopy: ["a", "c"] });
  });
});
