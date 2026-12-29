import { AllowSchemaInitializations } from "../../../src/schema-initialization";
import { connectFakeDatabase } from "../../formal/fake-server";
import { FakeDatabase } from "./fake-mongo";

/** The database the driver answers with; each scenario puts a fresh one here. */
export const server = { database: new FakeDatabase() };

/**
 * Points the driver at the fake database and lets schemas initialize.
 */
export async function connectFake(): Promise<void> {
  const current = {
    listCollections: () => server.database.listCollections(),
    createCollection: (name: string) => server.database.createCollection(name),
    command: (...args: Parameters<FakeDatabase["command"]>) =>
      server.database.command(...args),
    collection: (name: string) => server.database.collection(name),
  };
  await connectFakeDatabase(current);
  AllowSchemaInitializations();
}
