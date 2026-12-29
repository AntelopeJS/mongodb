import { MongoBulkWriteError, MongoServerError } from "mongodb";
import { DuplicateKeyError } from "@antelopejs/interface-database";

import { isDocument, isString, PRIMARY_KEY } from "./utils";

/** What went wrong with a write, in terms a caller can act on without reading MongoDB codes. */
export type ExternalWriteErrorKind = "invalid" | "forbidden";

/** A write to an external collection the database, or the adapter on its behalf, refused. */
export class ExternalWriteError extends Error {
  public readonly kind: ExternalWriteErrorKind;
  public readonly fields: string[];
  public readonly code?: number;

  public constructor(
    message: string,
    kind: ExternalWriteErrorKind,
    fields: string[] = [],
    code?: number,
  ) {
    super(message);
    this.name = "ExternalWriteError";
    this.kind = kind;
    this.fields = fields;
    this.code = code;
  }
}

/** One refusal of the validation before a write, naming its field. */
export interface InvalidValue {
  field: string;
  reason: string;
}

/** The write a validation refused before it ran, naming every field that failed. */
export function InvalidValues(
  collection: string,
  failures: InvalidValue[],
): ExternalWriteError {
  return new ExternalWriteError(
    failures
      .map(
        (failure) =>
          `Field '${failure.field}' of ${collection} ${failure.reason}`,
      )
      .join("; "),
    "invalid",
    failures.map((failure) => failure.field),
  );
}

export const DUPLICATE_KEY_CODE = 11000;
const VALIDATION_CODE = 121;
const UNAUTHORIZED_CODE = 13;
/** MongoDB's name for the primary key index of every collection. */
export const PRIMARY_KEY_INDEX = "_id_";
/** Where MongoDB names the refused index in an E11000 message. */
export const DUPLICATE_INDEX_PATTERN =
  / index: (.+?)(?: collation: \{.+?\})? dup key/;

function ValidatorFields(error: MongoServerError): string[] {
  const errInfo =
    (error instanceof MongoBulkWriteError
      ? [error.writeErrors].flat()[0]?.errInfo
      : undefined) ?? error.errInfo;
  const details: unknown = errInfo?.details;
  const rules: unknown = isDocument(details)
    ? details.schemaRulesNotSatisfied
    : undefined;
  const ruleList: unknown[] = Array.isArray(rules) ? rules : [];
  const fields: string[] = [];
  for (const rule of ruleList) {
    if (!isDocument(rule)) {
      continue;
    }
    const properties: unknown = rule.propertiesNotSatisfied;
    const propertyList: unknown[] = Array.isArray(properties) ? properties : [];
    for (const property of propertyList) {
      const name: unknown = isDocument(property)
        ? property.propertyName
        : undefined;
      if (isString(name) && name) {
        fields.push(name);
      }
    }
    const named: unknown[] = [
      rule.missingProperties,
      rule.additionalProperties,
      rule.failingProperty,
    ].flat();
    fields.push(...named.filter(isString));
  }
  return fields;
}

const MAPPINGS = new Map<
  number,
  (error: MongoServerError, collection: string) => Error
>([
  [
    DUPLICATE_KEY_CODE,
    (error) => {
      const index = DUPLICATE_INDEX_PATTERN.exec(error.message)?.[1];
      const keyPattern: unknown = error.keyPattern;
      const keyFields = isDocument(keyPattern) ? Object.keys(keyPattern) : [];
      return new DuplicateKeyError(
        index === undefined || index === PRIMARY_KEY_INDEX
          ? PRIMARY_KEY
          : index,
        keyFields,
      );
    },
  ],
  [
    VALIDATION_CODE,
    (error, collection) => {
      const fields = ValidatorFields(error);
      return new ExternalWriteError(
        `The document breaks the validator of ${collection}${fields.length > 0 ? ` on ${fields.join(", ")}` : ""}`,
        "invalid",
        fields,
        Number(error.code),
      );
    },
  ],
  [
    UNAUTHORIZED_CODE,
    (error, collection) =>
      new ExternalWriteError(
        `The connected account may not write to ${collection}`,
        "forbidden",
        [],
        Number(error.code),
      ),
  ],
]);

/**
 * A server error from writing an external collection, as a readable error: a duplicate key is
 * interface-database's `DuplicateKeyError`, naming the native index and quoting no value.
 */
export function ExternalWriteFailure(error: Error, collection: string): Error {
  if (!(error instanceof MongoServerError)) {
    return error;
  }
  const mapping = MAPPINGS.get(Number(error.code));
  return mapping ? mapping(error, collection) : error;
}
