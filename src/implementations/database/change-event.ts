import type { Document } from "mongodb";

import { RECORDS_BEFORE } from "./change-images";

const CHANGE_TYPES = new Map([
  ["insert", "added"],
  ["replace", "modified"],
  ["update", "modified"],
  ["delete", "removed"],
]);

/** A change stream event in the shape the database interface streams. */
export function ToChangeEvent(event: Document) {
  const { [RECORDS_BEFORE]: recordsBefore, ...change } = event;
  const op: unknown = change.operationType;
  const before: unknown = change.fullDocumentBeforeChange;
  const after: unknown = change.fullDocument;
  return {
    changeType: CHANGE_TYPES.get(String(op)) ?? op,
    oldValue: recordsBefore === true ? before : undefined,
    newValue: op === "delete" ? undefined : after,
    _mongo: change,
  };
}
