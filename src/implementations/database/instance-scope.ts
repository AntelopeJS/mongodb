import type { Collection, Document } from "mongodb";
import { CROSS_INSTANCE } from "@antelopejs/interface-database/schema";

import { RECORDS_BEFORE } from "./change-images";
import { INSTANCE_FIELD, normalizeInstanceId } from "./utils";

export type InstanceContext =
  | { kind: "scoped"; instanceId: string | null }
  | { kind: "cross" };

export function resolveInstanceContext(
  instanceId: string | typeof CROSS_INSTANCE | undefined,
): InstanceContext {
  if (instanceId === CROSS_INSTANCE) {
    return { kind: "cross" };
  }
  return { kind: "scoped", instanceId: normalizeInstanceId(instanceId) };
}

/**
 * Whether a change event belongs to `instanceId`: it carries the document after the change or
 * before it, and the instance field of each one it carries equals `instanceId`. A stored `null`
 * is the default instance. The document after an update is read when the event is, so it can be
 * a row another instance created since under the same `_id`: an update belongs to an instance
 * only with the document before it, which the write recorded. An event that carries no document
 * belongs to no instance.
 */
function ChangeOfInstance(instanceId: string | null): Document {
  const owns = (image: string) => ({
    $eq: [`${image}.${INSTANCE_FIELD}`, { $literal: instanceId }],
  });
  const hasAfter = { $eq: [{ $type: "$fullDocument" }, "object"] };
  const hasBefore = `$${RECORDS_BEFORE}`;
  return {
    $and: [
      { $or: [hasAfter, hasBefore] },
      { $or: [{ $ne: ["$operationType", "update"] }, hasBefore] },
      { $or: [{ $not: [hasAfter] }, owns("$fullDocument")] },
      { $or: [{ $not: [hasBefore] }, owns("$fullDocumentBeforeChange")] },
    ],
  };
}

export function buildInitialPipeline(
  instance: InstanceContext,
  isChangeStream: boolean,
): Document[] {
  if (instance.kind !== "scoped") {
    return [];
  }
  if (isChangeStream) {
    return [{ $match: { $expr: ChangeOfInstance(instance.instanceId) } }];
  }
  return [{ $match: { [INSTANCE_FIELD]: instance.instanceId } }];
}

/**
 * Refuses a change feed of one instance, or of filtered rows, on a collection that records no
 * pre-images. The document before a delete, or before an update that takes a row out, tells whether
 * the feed holds that row, so without it the feed would silently miss them. The module creates its collections with pre-images;
 * one created outside it, or with them turned off, needs a `collMod`, which the module does not run
 * on an existing collection because a `readWrite` account may not.
 */
export async function RequirePreImages(collection: Collection): Promise<void> {
  const name = collection.collectionName;
  const recording = await collection.db
    .listCollections(
      { name, "options.changeStreamPreAndPostImages.enabled": true },
      { nameOnly: false },
    )
    .toArray();
  if (recording.length === 0) {
    throw new Error(
      `changes() of one instance, or of filtered rows, needs change stream pre-images, which collection ${name} does not record, so the feed would miss updates and deletes: enable them with db.runCommand({ collMod: "${name}", changeStreamPreAndPostImages: { enabled: true } })`,
    );
  }
}
