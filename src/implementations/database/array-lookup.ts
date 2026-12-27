import type { Document } from "mongodb";
import type { QueryStage } from "@antelopejs/interface-database/common";

import { ResolveIndex, SingleIndexField } from "./indexes";
import { RefuseExternalArrayLookup } from "./external-refusals";
import { NestedStages } from "./index-hints";
import { type DecodedOperand, PRIMARY_KEY, Temporary } from "./utils";

/** The other side of a `get` or `getAll` inside a `map` over an array. */
interface ArrayLookupSide {
  collection: string;
  schemaId: string;
  tableName: string;
  initialFilter: Document[];
  singleElement: boolean;
}

/** The other side of a `get` or `getAll` that more stages follow. */
interface ArrayQuerySide extends ArrayLookupSide {
  hint?: Document;
  pipeline: Document[];
  valueIn(field: string): string;
}

/** The `$lookup` stage over a whole array, and the expression picking each element's match. */
export interface ArrayLookupPlan {
  stage: Document;
  match: Document;
}

const KEYS = "keys";
const ROWS = "rows";

/** `array` as read, or the error `$in` throws when it is no array: a join would answer no row instead. */
function RefuseNonArray(array: string): Document {
  return { $cond: [{ $in: ["$_id", array] }, array, array] };
}

/** The stages answering one document that holds `array`, or none when the other table holds no row. */
function HoldArray(right: ArrayLookupSide, array: string): Document[] {
  return [
    ...right.initialFilter,
    { $limit: 1 },
    { $replaceRoot: { newRoot: { [KEYS]: RefuseNonArray(array) } } },
  ];
}

/**
 * A `get` or `getAll` inside a `map` over an array: `$lookup` variables do not reach a `$map`, so
 * one `$lookup` joins every element's match, and a `$filter` picks each element's.
 * Refused on an external collection, whose raw documents this would answer.
 */
export function ArrayLookup(
  right: ArrayLookupSide,
  getStage: QueryStage<"get" | "getAll">,
  key: DecodedOperand,
  source: DecodedOperand,
  as: string,
): ArrayLookupPlan {
  RefuseExternalArrayLookup(right);
  const matchField =
    getStage.stage === "get"
      ? "_id"
      : SingleIndexField(
          ResolveIndex(
            right.schemaId,
            right.tableName,
            getStage.options?.index,
          ),
        );
  const array = Temporary("arr");
  const variable = `$$${array}`;
  const join: Document = {
    from: right.collection,
    pipeline: [
      ...right.initialFilter,
      { $match: { $expr: { $in: [`$${matchField}`, variable] } } },
    ],
    as: ROWS,
  };
  const isDotted = matchField.includes(".");
  if (!isDotted) {
    join.localField = KEYS;
    join.foreignField = matchField;
  }
  const picked = {
    $filter: {
      input: { $ifNull: [{ $first: `$${as}.${ROWS}` }, []] },
      as: "bdoc",
      cond: { $eq: [`$$bdoc.${matchField}`, key] },
    },
  };
  return {
    stage: {
      $lookup: {
        from: right.collection,
        let: { [array]: source },
        pipeline: [...HoldArray(right, variable), { $lookup: join }],
        as,
      },
    },
    match: right.singleElement
      ? { $ifNull: [{ $first: picked }, null] }
      : picked,
  };
}

/**
 * A `get` or `getAll` that more stages follow, inside a `map` over an array. One `$lookup` runs the whole
 * query for each distinct element, under the `$map` variable `element`, and `match` answers the
 * rows of the element the `$map` is on. The query reads the outer row as the variable `root`.
 */
export function ArrayQueryLookup(
  right: ArrayQuerySide,
  element: string,
  source: DecodedOperand,
  root: string,
  as: string,
): ArrayLookupPlan {
  RefuseExternalArrayLookup(right);
  const array = Temporary("arr");
  const found = Temporary("found");
  const ofElement = {
    $filter: {
      input: `$${as}`,
      as: "bkey",
      cond: { $eq: [`$$bkey.${PRIMARY_KEY}`, element] },
    },
  };
  return {
    stage: {
      $lookup: {
        from: right.collection,
        let: { [array]: source, [root]: "$$ROOT" },
        pipeline: [
          ...HoldArray(right, `$$${array}`),
          { $unwind: `$${KEYS}` },
          { $group: { [PRIMARY_KEY]: `$${KEYS}` } },
          {
            $lookup: {
              from: right.collection,
              let: { [element.slice("$$".length)]: `$${PRIMARY_KEY}` },
              pipeline: NestedStages(right),
              as: ROWS,
            },
          },
        ],
        as,
      },
    },
    match: {
      $let: {
        vars: { [found]: { $first: ofElement } },
        in: { $ifNull: [right.valueIn(`$${found}.${ROWS}`), []] },
      },
    },
  };
}
