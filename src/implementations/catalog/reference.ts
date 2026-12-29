import type {
  Measure,
  ReferenceCheck,
  ReferenceMatch,
} from "@antelopejs/interface-database-catalog";
import type { Document } from "mongodb";

import type { KeyClass } from "../database/external-descriptor";
import { type BsonValue, KeyValues } from "../database/external-read";
import { isString, PRIMARY_KEY } from "../database/utils";
import { type Located, Locate, SelectColumns } from "./locate";
import { Mapped, Measured } from "./measures";
import { TextOf } from "./text";

/** The most distinct child values a check probes the target with. */
const CHECKED_VALUES = 1000;

interface ValueRow {
  _id: BsonValue;
  rows: number;
}

/** The values a child value may be stored as on the target side, the way a key is addressed. */
function Candidates(
  text: string,
  value: BsonValue,
  key: KeyClass | undefined,
): BsonValue[] {
  if (key) {
    return KeyValues(key, [text]);
  }
  return [
    value,
    text,
    ...KeyValues("objectId", [text]),
    ...KeyValues("uuid", [text]),
  ];
}

/** The text a value compares by. A string stays apart from the id or the number it spells. */
function ComparedText(value: Document[keyof Document]): string | undefined {
  return isString(value) ? JSON.stringify(value) : TextOf(value);
}

async function FoundTexts(
  to: Located,
  column: string,
  candidates: BsonValue[],
): Promise<Measure<Set<string>>> {
  const measured = await Measured<{ _id: Document[keyof Document] }>(
    { ...to.source, stages: [] },
    [
      { $match: { [column]: { $in: candidates } } },
      { $group: { _id: `$${column}` } },
    ],
  );
  return Mapped(
    measured,
    (rows) => new Set(rows.flatMap((row) => ComparedText(row._id) ?? [])),
  );
}

/**
 * How many of a field's non-null values another field holds, for a reference neither database
 * declares: up to 1000 distinct child values from the sample, each converted the way the target
 * stores it, probed in one indexed `$in`.
 */
export async function CheckColumnReference(
  check: ReferenceCheck,
): Promise<Measure<ReferenceMatch>> {
  const from = await Locate(check.from.relation);
  SelectColumns(from, [check.from.column]);
  const to = await Locate(check.to.relation);
  SelectColumns(to, [check.to.column]);
  const { source } = from;
  const field = check.from.column;
  const grouped = await Measured<ValueRow>(source, [
    { $match: { [field]: { $ne: null } } },
    { $group: { _id: `$${field}`, rows: { $sum: 1 } } },
    { $sort: { rows: -1 } },
    { $limit: CHECKED_VALUES },
  ]);
  if (grouped.status !== "ok") {
    return grouped;
  }
  const values = grouped.value;
  const key = check.to.column === PRIMARY_KEY ? to.key : undefined;
  const candidates = values.map((row) =>
    Candidates(TextOf(row._id) ?? "", row._id, key),
  );
  const found = await FoundTexts(to, check.to.column, candidates.flat());
  if (found.status !== "ok") {
    return found;
  }
  const foundTexts = found.value;
  const checkedRows = values.reduce((total, row) => total + row.rows, 0);
  const foundRows = values
    .filter((row, index) =>
      [TextOf(row._id), ...candidates[index].map(ComparedText)].some(
        (text) => text !== undefined && foundTexts.has(text),
      ),
    )
    .reduce((total, row) => total + row.rows, 0);
  return {
    status: "ok",
    value: {
      containment: checkedRows > 0 ? foundRows / checkedRows : 0,
      checkedRows,
      sampled: source.sample !== null || values.length === CHECKED_VALUES,
      targetIsKey: key !== undefined,
    },
  };
}
