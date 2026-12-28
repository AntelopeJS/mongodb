import { type Collection, MongoServerError } from "mongodb";

import { TimeLimit } from "./external-probe";
import type { BsonValue } from "./external-read";

const FAILED_TO_PARSE_CODE = 9;
const CONVERSION = { format: "uuid", onError: null, onNull: null };

/** Whether the server converts a UUID to its text and back, which MongoDB does since 8.0. */
let isConverted = false;

function ToText(value: BsonValue): BsonValue {
  return { $convert: { input: value, to: "string", ...CONVERSION } };
}

/** Learns from a collection the account reads whether its server converts UUIDs: an older one refuses to parse the option. */
export async function ProbeUuidConversion(
  collection: Collection,
): Promise<void> {
  try {
    await collection
      .aggregate(
        [{ $limit: 1 }, { $project: { _id: ToText("$_id") } }],
        TimeLimit(),
      )
      .toArray();
    isConverted = true;
  } catch (error) {
    if (
      !(error instanceof MongoServerError) ||
      error.code !== FAILED_TO_PARSE_CODE
    ) {
      throw error;
    }
    isConverted = false;
  }
}

/** The text of a stored UUID, null for another binary value. An older server leaves both as stored. */
export function UuidText(value: BsonValue): BsonValue {
  return isConverted ? ToText(value) : value;
}

/** The UUID a text spells, or a UUID itself, null for any other value. An older server leaves the value as it is. */
export function StoredUuid(value: BsonValue): BsonValue {
  const to = { type: "binData", subtype: 4 };
  return isConverted
    ? { $convert: { input: value, to, ...CONVERSION } }
    : value;
}
