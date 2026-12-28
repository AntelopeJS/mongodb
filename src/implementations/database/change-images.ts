import type { Document } from "mongodb";

export const DOCUMENT_AFTER = "fullDocument";
export const DOCUMENT_BEFORE = "fullDocumentBeforeChange";
export const DOCUMENT_KEY = "documentKey";

/** The field that tells whether an event recorded the document before the change, whatever a later stage maps it to. */
export const RECORDS_BEFORE = "recordsDocumentBefore";

/** The stages every feed starts from. */
export const CHANGE_EVENTS: Document[] = [
  {
    $changeStream: {
      fullDocument: "updateLookup",
      fullDocumentBeforeChange: "whenAvailable",
    },
  },
  {
    $addFields: {
      [RECORDS_BEFORE]: { $eq: [{ $type: `$${DOCUMENT_BEFORE}` }, "object"] },
    },
  },
];

/** The events with a document after the change. MongoDB looks up the one of an update, and answers `null` once the row is gone. */
const HAS_DOCUMENT_AFTER = {
  $or: [
    { operationType: { $in: ["insert", "replace"] } },
    { [DOCUMENT_AFTER]: { $ne: null } },
  ],
};

/**
 * The `$match` of the change events whose document passes a filter after the change or before it, so
 * a feed also delivers the delete of a selected row and the change that takes it out.
 */
export function EitherImage(after: Document, before: Document): Document {
  return {
    $match: {
      $or: [
        { $and: [HAS_DOCUMENT_AFTER, after] },
        { $and: [{ [RECORDS_BEFORE]: true }, before] },
      ],
    },
  };
}
