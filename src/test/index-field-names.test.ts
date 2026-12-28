import { expect } from "chai";
import { randomUUID } from "node:crypto";
import { IsDuplicateKeyError } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

import { GetCollection } from "../connection";
import { collectionName } from "../implementations/database/utils";

const DRIVER_INDEX_TYPES = ["text", "2d", "2dsphere"];

describe("a unique index on a field that has the name of a MongoDB index type", () => {
  for (const field of DRIVER_INDEX_TYPES) {
    it(`refuses only a repeated ${field}, beside two indexes that share their fields`, async () => {
      const schemaId = `index-names-${randomUUID()}`;
      const schema = new Schema<{ notes: Record<string, string> }>(schemaId, {
        notes: {
          fields: {},
          indexes: {
            [field]: { unique: true },
            author: {},
            byAuthor: { fields: ["author"] },
          },
        },
      });
      const insert = (_id: string, value: string) =>
        schema
          .instance("tenant")
          .table("notes")
          .insert({ _id, [field]: value })
          .run();

      try {
        await insert("a", "one");
        expect(await insert("b", "two")).to.deep.equal(["b"]);
        const repeated = await insert("c", "one").catch(
          (error: unknown) => error,
        );
        expect(IsDuplicateKeyError(repeated)).to.equal(true);
      } finally {
        const notes = await GetCollection(collectionName(schemaId, "notes"));
        await notes.drop();
      }
    });
  }
});
