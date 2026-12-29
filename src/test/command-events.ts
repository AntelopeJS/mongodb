import type { CommandStartedEvent } from "mongodb";

import { GetDatabase } from "../connection";

/** Records every `commandStarted` event the module's client emits while `work` runs. */
export async function StartedCommands<T>(
  work: () => PromiseLike<T>,
): Promise<CommandStartedEvent[]> {
  const { client } = await GetDatabase();
  const events: CommandStartedEvent[] = [];
  const onCommand = (event: CommandStartedEvent) => {
    events.push(event);
  };
  client.on("commandStarted", onCommand);
  try {
    await work();
  } finally {
    client.off("commandStarted", onCommand);
  }
  return events;
}
