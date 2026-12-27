import assert from "node:assert";

import { isString, StageId, type QueryStage } from "./utils";
import { IsQueryStage } from "@antelopejs/interface-database/common";
import { SelectionQuery } from "./selection";
import { RunAtomicMutation } from "./atomic";
import type { AggregationPipeline } from "./pipeline";
import type { CursorValue } from "./pipeline-core";
import { CreateInstance, DestroyInstance, ListInstances } from "./instances";
import { SchemaInitialized } from "../../schema-initialization";
import { IsExternal } from "../../config";
import {
  ExternalAtomicRefusal,
  ExternalInstanceRefusal,
} from "./external-refusals";

type LifecycleHandler = (
  schemaId: string,
  stage: QueryStage,
) => Promise<string | string[] | void>;

const LIFECYCLE_HANDLERS = new Map<string, LifecycleHandler>([
  [
    "createInstance",
    (schemaId, stage) => CreateInstance(schemaId, StageId(stage)),
  ],
  [
    "destroyInstance",
    (schemaId, stage) => DestroyInstance(schemaId, StageId(stage)),
  ],
  ["listInstances", (schemaId) => ListInstances(schemaId)],
]);

/**
 * The lifecycle stages on an external instance, whose collections have no instances: creating or
 * destroying one is refused rather than recorded nowhere, and the list of them is empty.
 */
const EXTERNAL_LIFECYCLE_HANDLERS = new Map<string, LifecycleHandler>([
  [
    "createInstance",
    (_schemaId, stage) => Promise.reject(ExternalInstanceRefusal(stage.stage)),
  ],
  [
    "destroyInstance",
    (_schemaId, stage) => Promise.reject(ExternalInstanceRefusal(stage.stage)),
  ],
  ["listInstances", () => Promise.resolve([])],
]);

function tryHandleLifecycle(
  stages: QueryStage[],
): ReturnType<LifecycleHandler> | undefined {
  if (stages.length !== 2 || stages[0]?.stage !== "schema") {
    return undefined;
  }
  const handler = (
    IsExternal() ? EXTERNAL_LIFECYCLE_HANDLERS : LIFECYCLE_HANDLERS
  ).get(stages[1].stage);
  if (!handler) {
    return undefined;
  }
  const schemaId: unknown = stages[0].options?.id;
  assert(isString(schemaId), "Lifecycle query missing schema id");
  return SchemaInitialized(schemaId).then(() => handler(schemaId, stages[1]));
}

async function schemaInitialized(stages: QueryStage[]): Promise<void> {
  if (stages[0]?.stage === "schema") {
    await SchemaInitialized(stages[0].options?.id);
  }
}

/**
 * Tells whether the stages are a wait for the indexes of a schema, or of one of
 * its instances. All instances share the collections, so both wait for the whole
 * schema.
 */
function isIndexWait(stages: QueryStage[]): boolean {
  const [schema, ...rest] = stages;
  const wait = rest.at(-1);
  return (
    schema?.stage === "schema" &&
    wait?.stage === "waitForIndexes" &&
    (rest.length === 1 || (rest.length === 2 && rest[0]?.stage === "instance"))
  );
}

export async function RunQuery(stages: QueryStage[]) {
  if (stages.some((stage) => stage.stage === "atomicMutation")) {
    await schemaInitialized(stages);
    if (IsExternal()) {
      const table = stages[2];
      throw ExternalAtomicRefusal(
        IsQueryStage(table, "table") ? table.options?.id : undefined,
      );
    }
    return RunAtomicMutation(stages);
  }
  if (isIndexWait(stages)) {
    await schemaInitialized(stages);
    return;
  }
  const lifecycle = tryHandleLifecycle(stages);
  if (lifecycle) {
    return await lifecycle;
  }
  const query = await SelectionQuery.decode(stages);
  return await query.run();
}

type CursorSource = Pick<AggregationPipeline, "readCursor" | "closeCursor">;

interface OpenQuery {
  opening: Promise<CursorSource>;
  query?: CursorSource;
}

/** What a cursor reads: the rows of a query, or the ids of a schema's instances in one batch. */
async function decodeCursor(stages: QueryStage[]): Promise<CursorSource> {
  const isList = stages.at(-1)?.stage === "listInstances";
  const list = isList ? tryHandleLifecycle(stages) : undefined;
  if (!list) {
    return SelectionQuery.decode(stages);
  }
  const unread = [await list].flat().filter(isString);
  return {
    readCursor: () => Promise.resolve(unread.splice(0)),
    closeCursor: () => Promise.resolve(),
  };
}

const openQueries: Record<number, OpenQuery> = {};

async function openQuery(
  reqId: number,
  stages: QueryStage[],
): Promise<CursorSource | undefined> {
  const entry = openQueries[reqId] ?? {
    opening: decodeCursor(stages),
  };
  openQueries[reqId] = entry;
  try {
    const query = await entry.opening;
    if (openQueries[reqId] !== entry) {
      return undefined;
    }
    entry.query = query;
    return query;
  } catch (error) {
    if (openQueries[reqId] === entry) {
      delete openQueries[reqId];
    }
    throw error;
  }
}

const WRITE_STAGES = new Set([
  "insert",
  "update",
  "replace",
  "delete",
  "createInstance",
  "destroyInstance",
]);

/** Refuses a write read as a cursor, which would open the rows it selects and never write. */
function RefuseCursorWrite(stages: QueryStage[]) {
  assert(
    !stages.some((stage) => stage.stage === "atomicMutation"),
    "atomicMutation cannot be read as a cursor",
  );
  const write = stages.find((stage) => WRITE_STAGES.has(stage.stage));
  assert(
    !write,
    `The '${write?.stage}' stage writes, so it cannot be read through a cursor: use run()`,
  );
}

export async function ReadCursor(
  reqId: number,
  stages: QueryStage[],
): Promise<CursorValue[]> {
  RefuseCursorWrite(stages);
  const query = await openQuery(reqId, stages);
  if (!query) {
    return [];
  }
  try {
    const batch = await query.readCursor();
    if (batch.length === 0) {
      delete openQueries[reqId];
    }
    return batch;
  } catch (error) {
    delete openQueries[reqId];
    try {
      await query.closeCursor();
    } catch {}
    throw error;
  }
}

export async function CloseCursor(reqId: number) {
  const query = openQueries[reqId]?.query;
  delete openQueries[reqId];
  await query?.closeCursor().catch(() => undefined);
}
