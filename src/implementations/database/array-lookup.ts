import type { Document } from "mongodb";
import type { QueryStage } from "@antelopejs/interface-database/common";

import { ResolveIndex, SingleIndexField } from "./indexes";
import { RefuseExternalArrayLookup } from "./external-refusals";
import { type DecodedOperand, Temporary } from "./utils";

/** The other side of a `get` or `getAll` inside a `map` over an array. */
interface ArrayLookupSide {
  collection: string;
  schemaId: string;
  tableName: string;
  initialFilter: Document[];
  singleElement: boolean;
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
        pipeline: [
          ...right.initialFilter,
          { $limit: 1 },
          { $replaceRoot: { newRoot: { [KEYS]: RefuseNonArray(variable) } } },
          { $lookup: join },
        ],
        as,
      },
    },
    match: right.singleElement
      ? { $ifNull: [{ $first: picked }, null] }
      : picked,
  };
}
