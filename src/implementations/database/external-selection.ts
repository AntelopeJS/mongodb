import type { Document } from "mongodb";
import type { CROSS_INSTANCE } from "@antelopejs/interface-database/schema";
import type { ValueProxyOrValue } from "@antelopejs/interface-database";
import type {
  IndexBound,
  IndexKeys,
} from "@antelopejs/interface-database/common";

import { ownEntry, PRIMARY_KEY } from "./utils";
import { GetExternalCollection } from "./schema";
import { IsConstantKeys, IsConstantValue } from "./expression";
import type { ExternalCollection, KeyClass } from "./external-descriptor";
import {
  type BsonValue,
  JoinKey,
  KeyExpression,
  KeyMatch,
  KeyValues,
  NativeFilter,
} from "./external-read";
import {
  ExternalFeedRefusal,
  KeylessRefusal,
  RefuseNamedInstance,
} from "./external-refusals";

const NOTHING: Document = { _id: { $in: [] } };
const KEY_ELEMENT = "key";
/** The type classes of an id that a string field reads as its text. */
const ID_CLASSES = ["objectId", "uuid"] as const;

/** The collection an external read addresses, refusing a named instance and a feed. */
export function ExternalTarget(
  schemaId: string,
  tableName: string,
  instanceId: string | typeof CROSS_INSTANCE | undefined,
  isChangeStream: boolean,
): ExternalCollection {
  RefuseNamedInstance(tableName, instanceId);
  if (isChangeStream) {
    throw ExternalFeedRefusal(tableName);
  }
  return GetExternalCollection(schemaId, tableName);
}

function RequireKey(external: ExternalCollection): KeyClass {
  if (!external.key) {
    throw KeylessRefusal(external);
  }
  return external.key;
}

/** The `$match` of `get`: a constant key parsed once, a runtime one converted on the server. */
export function KeyGetMatch(
  external: ExternalCollection,
  key: ValueProxyOrValue<string>,
  decoded: BsonValue,
): Document {
  const keyClass = RequireKey(external);
  return IsConstantKeys(key)
    ? KeyMatch(keyClass, [key])
    : { $expr: { $eq: ["$_id", JoinKey(KeyExpression(keyClass, decoded))] } };
}

/**
 * The native `$match` of `getAll` over constant keys of a single field, each converted the way
 * the field reads; undefined when the field cannot be compared natively.
 */
export function KeysFilter(
  external: ExternalCollection,
  field: string,
  keys: IndexKeys,
): Document | undefined {
  if (!IsConstantKeys(keys)) {
    return undefined;
  }
  const values = Array.isArray(keys) ? keys : [keys];
  if (field === PRIMARY_KEY) {
    return KeyMatch(RequireKey(external), values);
  }
  const filters = values.map((value) =>
    NativeFilter(external, {
      $eq: [`$$ROOT.${field}`, { $literal: value }],
    }),
  );
  if (!filters.every((filter) => filter !== undefined)) {
    return undefined;
  }
  return filters.length > 0 ? { $or: filters } : NOTHING;
}

/**
 * The native `$match` of `between` on `_id` with constant bounds; undefined for any other range,
 * which compares natively only when the field reads unchanged.
 */
export function KeyRange(
  external: ExternalCollection,
  field: string,
  low: IndexBound,
  high: IndexBound,
): Document | undefined {
  if (
    field !== PRIMARY_KEY ||
    !IsConstantValue(low) ||
    !IsConstantValue(high)
  ) {
    return undefined;
  }
  const keyClass = RequireKey(external);
  const [lowKey] = KeyValues(keyClass, [low]);
  const [highKey] = KeyValues(keyClass, [high]);
  return lowKey === undefined || highKey === undefined
    ? NOTHING
    : { _id: { $gte: lowKey, $lt: highKey } };
}

/** A reduction over a declared number field's native values, converted once at the end. */
export function NumericReduction(
  field: string,
  operator: string,
  wrapped: string,
): Document[] {
  const numeric = { $cond: [{ $isNumber: `$${field}` }, `$${field}`, null] };
  return [
    { $group: { _id: null, [wrapped]: { [operator]: numeric } } },
    { $set: { [wrapped]: { $toDouble: `$${wrapped}` } } },
  ];
}

/**
 * The values a lookup's local value matches on the other side, as an array `$lookup` matches any
 * element of: the local value converted to the key type class for `_id`, else the value itself and,
 * when the other field holds ObjectIds or UUIDs, its form as one. A local array matches each element.
 * A value that converts to nothing is dropped, since a null candidate would match every document
 * missing the field.
 */
export function LookupCandidates(
  other: ExternalCollection,
  otherKey: string,
  local: string,
): Document {
  const key = otherKey === PRIMARY_KEY ? other.key : undefined;
  const nativeTypes = ownEntry(other.fields, otherKey)?.nativeTypes ?? [];
  const ids = ID_CLASSES.filter((type) => nativeTypes.includes(type));
  const convert = (value: string): BsonValue[] => {
    if (key) {
      return [KeyExpression(key, value)];
    }
    return [value, ...ids.map((type) => KeyExpression(type, value))];
  };
  const element = `$$${KEY_ELEMENT}`;
  const candidates = {
    $cond: [
      { $isArray: local },
      {
        $reduce: {
          input: {
            $map: { input: local, as: KEY_ELEMENT, in: convert(element) },
          },
          initialValue: [],
          in: { $concatArrays: ["$$value", "$$this"] },
        },
      },
      convert(local),
    ],
  };
  return {
    $filter: {
      input: candidates,
      as: KEY_ELEMENT,
      cond: { $ne: [element, null] },
    },
  };
}
