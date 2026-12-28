import { expect } from "chai";
import type { CommandStartedEvent, MongoClient } from "mongodb";
import { GetClient } from "@antelopejs/interface-mongodb";
import {
  Schema,
  type SchemaDefinition,
} from "@antelopejs/interface-database/schema";

import * as connection from "../connection";
import { collectionName } from "../implementations/database/utils";

const SCHEMA_IDS = ["warm-orders", "warm-stock"];
const TABLE_IDS = ["first", "second", "third"];
const REFUSED_SCHEMA_ID = "warm-refused";
const UNAUTHORIZED_CODE = 13;

const definition: SchemaDefinition = Object.fromEntries(
  TABLE_IDS.map((tableId) => [
    tableId,
    { fields: {}, indexes: { code: { unique: true }, status: {} } },
  ]),
);

/** Registers the schemas in one turn, as a start does, and answers once their indexes are ready. */
async function startSchemas(schemaIds: string[]): Promise<void> {
  const schemas = schemaIds.map((id) => new Schema(id, definition));
  await Promise.all(schemas.map((schema) => schema.waitForIndexes().run()));
}

async function commandsOf(
  client: MongoClient,
  run: () => Promise<void>,
): Promise<string[]> {
  const commands: string[] = [];
  const onCommand = ({ commandName }: CommandStartedEvent) => {
    commands.push(commandName);
  };
  client.on("commandStarted", onCommand);
  try {
    await run();
  } finally {
    client.off("commandStarted", onCommand);
  }
  return commands;
}

async function uniqueKeys(schemaId: string): Promise<string[][]> {
  const db = await connection.GetDatabase();
  const indexes = await Promise.all(
    TABLE_IDS.map((tableId) =>
      db.collection(collectionName(schemaId, tableId)).indexes(),
    ),
  );
  return indexes
    .flat()
    .filter((index) => index.unique === true)
    .map((index) => Object.keys(index.key));
}

describe("a start on collections and indexes that match the schemas", () => {
  after(async () => {
    const db = await connection.GetDatabase();
    await Promise.all(
      [...SCHEMA_IDS, REFUSED_SCHEMA_ID].flatMap((schemaId) =>
        TABLE_IDS.map((tableId) =>
          db.dropCollection(collectionName(schemaId, tableId)),
        ),
      ),
    );
  });

  it("reads every table of every schema in one command", async () => {
    await startSchemas(SCHEMA_IDS);

    const commands = await commandsOf(await GetClient(), () =>
      startSchemas(SCHEMA_IDS),
    );

    expect(commands).to.deep.equal(["aggregate"]);
  });

  it("builds the indexes when the server refuses that command", async () => {
    const client = await GetClient();
    const admin = client.db("admin");
    await admin.command({
      configureFailPoint: "failCommand",
      mode: { times: 1 },
      data: { failCommands: ["aggregate"], errorCode: UNAUTHORIZED_CODE },
    });

    const commands = await commandsOf(client, () =>
      startSchemas([REFUSED_SCHEMA_ID]),
    ).finally(() =>
      admin.command({ configureFailPoint: "failCommand", mode: "off" }),
    );

    expect(commands.slice(0, 2)).to.deep.equal([
      "aggregate",
      "listCollections",
    ]);
    expect(await uniqueKeys(REFUSED_SCHEMA_ID)).to.deep.equal(
      TABLE_IDS.map(() => ["_instance", "code"]),
    );
  });
});
