import type { ClientSession, MongoClient } from "mongodb";
import { BatchNotAppliedError } from "@antelopejs/interface-database/batch";
import { IsQueryStage } from "@antelopejs/interface-database/common";

import { IsExternal } from "../../config";
import { GetDatabase } from "../../connection";
import { SchemaInitialized } from "../../schema-initialization";
import { RunAtomicMutation } from "./atomic";
import { ExternalBatchRefusal } from "./external-refusals";
import type { QueryAnswer } from "./pipeline-core";
import { SelectionQuery } from "./selection";
import type { QueryStage } from "./utils";

/** One query of a batch, decoded, which runs in the transaction `session` holds. */
type BatchStep = (session: ClientSession) => Promise<QueryAnswer>;

function AtomicStep(stages: QueryStage[], position: number): BatchStep {
  return async (session) => {
    const outcome = await RunAtomicMutation(stages, session);
    if (outcome !== "applied") {
      throw new BatchNotAppliedError(position);
    }
    return outcome;
  };
}

async function ReadyStep(
  stages: QueryStage[],
  position: number,
): Promise<BatchStep> {
  if (IsExternal()) {
    const table = stages[2];
    throw ExternalBatchRefusal(
      IsQueryStage(table, "table") ? table.options.id : undefined,
    );
  }
  if (IsQueryStage(stages.at(-1), "atomicMutation")) {
    return AtomicStep(stages, position);
  }
  const query = await SelectionQuery.decode(stages);
  return (session) => {
    query.session = session;
    return query.run();
  };
}

/** Refuses a standalone server, which has no transactions: a replica set and a sharded cluster do. */
async function RequireTransactions(client: MongoClient): Promise<void> {
  const { setName, msg } = await client.db("admin").command({ hello: 1 });
  if (setName === undefined && msg !== "isdbgrid") {
    throw new Error(
      "A batch needs the transactions of a MongoDB replica set, and this server is a standalone: start it with --replSet, one member is enough. Nothing of the batch is stored",
    );
  }
}

/**
 * Runs the queries of a batch in order in one transaction, so all of them apply or none. The driver
 * runs the whole batch again after a write conflict, for up to two minutes.
 */
export async function RunBatch(
  schemaId: string,
  queries: QueryStage[][],
): Promise<QueryAnswer[]> {
  await SchemaInitialized(schemaId);
  const steps = await Promise.all(
    queries.map((stages, at) => ReadyStep(stages, at + 1)),
  );
  const { client } = await GetDatabase();
  await RequireTransactions(client);
  return client.withSession((session) =>
    session.withTransaction(
      async () => {
        const answers: QueryAnswer[] = [];
        for (const run of steps) {
          answers.push(await run(session));
        }
        return answers;
      },
      { readPreference: "primary" },
    ),
  );
}
