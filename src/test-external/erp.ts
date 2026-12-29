import { expect } from "chai";
import type { Document, MongoClient } from "mongodb";
import {
  Schema,
  type SchemaDefinition,
} from "@antelopejs/interface-database/schema";

import { SchemaInitialized } from "../schema-initialization";
import { AdminClient, CLIENT_DATABASE, WRITER_USER } from "./fixture";

const ERP = "erp";
const STRUCTURE_COMMANDS = [
  "create",
  "collMod",
  "createIndexes",
  "dropIndexes",
  "drop",
  "dropDatabase",
];
const WRITE_OPERATIONS = ["insert", "update", "remove"];

/**
 * The fixture declared as a generator writes it from the catalog: native names, `_id` on each
 * collection whose keys share one type class, and none on the others.
 */
const ERP_DEFINITION: SchemaDefinition = {
  customers: {
    fields: {
      _id: "string",
      name: "string",
      email: "string",
      segment: "string",
      createdAt: "date",
      address: "object",
      tags: "string[]",
      points: "number",
      ref: "string",
      score: "number",
    },
    indexes: {
      email: { fields: ["email"], unique: true },
      segment: { fields: ["segment", "createdAt"] },
    },
  },
  products: {
    fields: {
      _id: "string",
      label: "string",
      price: "number",
      cost: "number",
      stock: "number",
      active: "boolean",
    },
    indexes: {},
  },
  orders: {
    fields: {
      _id: "string",
      customerId: "string",
      status: "string",
      orderedAt: "date",
      total: "number",
      lines: "object[]",
      note: "string",
    },
    indexes: {
      customerId: { fields: ["customerId"] },
      status: { fields: ["status", "orderedAt"] },
    },
  },
  invoices: {
    fields: {
      _id: "string",
      orderRef: "string",
    },
    indexes: {},
  },
  suppliers: {
    fields: {
      _id: "string",
      name: "string",
    },
    indexes: {},
  },
  order_lines: {
    fields: { _id: "string", sku: "string" },
    indexes: {},
  },
  mixed_ids: { fields: { v: "string" }, indexes: {} },
  big_customers: { fields: { name: "string", segment: "string" }, indexes: {} },
  metrics: {
    fields: { at: "date", sensor: "string", value: "number" },
    indexes: {},
  },
};

/** A value a row of the fixture answers. */
type ErpValue =
  | string
  | number
  | boolean
  | Date
  | null
  | string[]
  | ErpObject
  | ErpObject[];

/** An embedded document of the fixture: an address, or an order line. */
interface ErpObject {
  [field: string]: string | number;
}

interface ErpRow {
  [field: string]: ErpValue;
}

export interface ErpTables {
  [table: string]: ErpRow;
}

/** Registers a declaration and waits for it, as a generated module's startup does. */
export async function RegisterErp(
  definition: SchemaDefinition = ERP_DEFINITION,
  schemaId: string = ERP,
): Promise<Schema<ErpTables>> {
  const schema = new Schema<ErpTables>(schemaId, definition);
  await SchemaInitialized(schemaId);
  return schema;
}

/** The answer a native aggregation over the same documents gives, as the client's owner runs it. */
export async function Native(
  collection: string,
  pipeline: Document[],
): Promise<Document[]> {
  const admin = await AdminClient();
  try {
    return await admin
      .db(CLIENT_DATABASE)
      .collection(collection)
      .aggregate(pipeline)
      .toArray();
  } finally {
    await admin.close();
  }
}

export async function NativeCount(
  collection: string,
  filter: Document = {},
): Promise<number> {
  const [counted] = await Native(collection, [
    { $match: filter },
    { $count: "n" },
  ]);
  return Number(counted?.n ?? 0);
}

/** Runs `work` and returns the `Error` it rejects with, throwing if it resolves instead. */
export async function Refusal<T>(work: () => PromiseLike<T>): Promise<Error> {
  try {
    await work();
  } catch (error) {
    if (error instanceof Error) {
      return error;
    }
  }
  throw new Error("the operation was expected to be refused");
}

/** Asserts the profiler recorded commands from the module, none of them a write or structure command. */
export async function AssertReadOnlyCommands(
  admin: MongoClient,
): Promise<void> {
  const commands = await admin
    .db(CLIENT_DATABASE)
    .collection("system.profile")
    .find({ user: `${WRITER_USER}@${CLIENT_DATABASE}` })
    .toArray();
  const offending = commands.filter(
    (entry) =>
      WRITE_OPERATIONS.some((operation) => operation === entry.op) ||
      STRUCTURE_COMMANDS.some((name) => entry.command?.[name] !== undefined),
  );
  expect(commands.length).to.be.greaterThan(0);
  expect(offending).to.deep.equal([]);
}
