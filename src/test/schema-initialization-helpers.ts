import sinon from "sinon";
import timers from "node:timers";
import type { CommandStartedEvent, MongoClient } from "mongodb";
import type { SchemaDefinition } from "@antelopejs/interface-database/schema";

export const schema: SchemaDefinition = {
  records: {
    fields: { externalId: "string" },
    indexes: { externalId: { fields: ["externalId"] } },
  },
};

export function useFakeGlobalTimeouts(): sinon.SinonFakeTimers {
  const driverTimers = {
    setTimeout: timers.setTimeout,
    clearTimeout: timers.clearTimeout,
  };
  const clock = sinon.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  Object.assign(timers, driverTimers);
  return clock;
}

export { setImmediate as waitForNextTurn } from "node:timers/promises";

export function getConnectionUrl(client: MongoClient): string {
  const hosts = client.options.hosts.join(",");
  const replicaSet = client.options.replicaSet;
  const query = replicaSet
    ? `?replicaSet=${encodeURIComponent(replicaSet)}`
    : "";
  return `mongodb://${hosts}/${query}`;
}

export function waitForCommand(client: MongoClient, commandName: string) {
  return new Promise<void>((resolve) => {
    const onCommand = (event: CommandStartedEvent) => {
      if (event.commandName !== commandName) {
        return;
      }
      client.off("commandStarted", onCommand);
      resolve();
    };
    client.on("commandStarted", onCommand);
  });
}
