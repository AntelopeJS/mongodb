import type { Document } from "mongodb";

import { MAX_SLICE_COUNT } from "./expression";
import {
  type GroupMapperStages,
  Holds,
  JoinRowStages,
  ReadInPlace,
} from "./group-rows";
import { NO_ROWS_FILTER } from "./pipeline-core";
import { isDocument, ownEntry, Temporary } from "./utils";

/** One field of a group mapper: the pipeline its stream compiled to, over the temporary `field`. */
export interface GroupMapperField {
  field: string;
  pipeline: Document[];
  singleElement: boolean;
}

/** How the rows of a group are partitioned, and ordered, ahead of the `$group`. */
export interface GroupWindow {
  partitionBy: Document;
  sortBy?: Document;
}

/**
 * An order of the rows ahead of any slice. `at` is the length of the field's row-wise stages when the
 * order came, so the order reads the field's value as it was then.
 */
interface RowOrder {
  order: Document;
  at: number;
}

const ROW_STAGES = new Set([
  "$addFields",
  "$replaceRoot",
  "$project",
  "$unset",
  "$lookup",
]);

const SLICE_STAGES = new Set(["$skip", "$limit"]);

const STAGE_NAMES = new Map([
  ["$group", "a reduction"],
  ["$match", "a filter"],
  ["$sort", "an orderBy"],
  ["$skip", "a slice or nth"],
  ["$limit", "a slice or nth"],
  ["$unwind", "a join"],
  ["$unionWith", "a union"],
]);

function IsNumber<Value>(value: Value): value is Value & number {
  return typeof value === "number";
}

function Describe(operator: string): string {
  return STAGE_NAMES.get(operator) ?? `the ${operator} stage`;
}

function Refuse(reason: string): never {
  throw new Error(`Unsupported group mapper: ${reason}`);
}

function Entries(document: Document): [string, unknown][] {
  return Object.entries(document);
}

function Single(document: Document): [string, unknown] {
  return Entries(document)[0] ?? Refuse("an empty stage");
}

function Body(stage: Document, operator: string): Document {
  const body: unknown = ownEntry(stage, operator);
  return isDocument(body) ? body : Refuse(`a ${operator} without a document`);
}

/**
 * `value` cut down to what `$sort` reads on the path `fields` below it, so `$sort` on the copy ranks
 * as it ranks `value`: an array keeps every element, a document keeps only the next field of the
 * path, and any other value stays whole. From a numeric field on, which `$sort` reads as an array
 * index, the value stays whole.
 */
function SortCopy(
  value: string | Document,
  fields: string[],
): string | Document {
  const [field, ...rest] = fields;
  if (field === undefined || /^\d+$/.test(field)) {
    return value;
  }
  const narrow = (input: string): Document => ({
    $cond: [
      { $eq: [{ $type: input }, "object"] },
      { [field]: SortCopy({ $getField: { field, input } }, rest) },
      input,
    ],
  });
  return {
    $let: {
      vars: { value },
      in: {
        $cond: [
          { $isArray: "$$value" },
          { $map: { input: "$$value", in: narrow("$$this") } },
          narrow("$$value"),
        ],
      },
    },
  };
}

/**
 * The top-level fields of the value of `field` that `stages` read before one of them writes it anew,
 * or undefined when they need it whole.
 */
function FieldsReadBeforeWrite(
  field: string,
  stages: Document[],
): string[] | undefined {
  const written = stages.findIndex(
    (stage) =>
      "$replaceRoot" in stage ||
      ("$addFields" in stage &&
        Object.hasOwn(Body(stage, "$addFields"), field)),
  );
  const early = stages.slice(0, written + 1);
  const names = new Set<string>();
  const readsWhole = (text: string) => {
    const [, after] = text.split(field, 2);
    if (after === undefined) {
      return false;
    }
    if (!after.startsWith(".")) {
      return true;
    }
    names.add(after.split(".")[1]);
    return false;
  };
  const needsWhole = early.some(
    (stage) =>
      "$project" in stage ||
      "$unset" in stage ||
      Holds(
        "$sort" in stage ? Object.keys(Body(stage, "$sort")) : stage,
        readsWhole,
      ),
  );
  return written < 0 || needsWhole ? undefined : [...names];
}

/** Walks the compiled stages of one mapper field and sorts each to its place around the `$group`. */
class GroupFieldSplit {
  private readonly keepName = Temporary("groupkeep");
  private readonly keep = `$${this.keepName}`;
  private readonly fieldRef: string;
  /** The filters of the field so far: an expression, or `keep` once a stage wrote it on the row. */
  private gate?: unknown;
  private readonly orders: RowOrder[] = [];
  /** The first slice and every stage behind it, which read the rows the `$group` collected. */
  private readonly onCollected: Document[] = [];
  private readonly beforeGroup: Document[] = [];
  private readonly afterGroup: Document[] = [];
  private accumulators?: Document;

  public constructor(
    public readonly field: string,
    private readonly singleElement: boolean,
  ) {
    this.fieldRef = `$${field}`;
  }

  /** Whether the field answers its rows in an order, rather than reducing them to one value. */
  public get readsOrder(): boolean {
    return this.accumulators === undefined;
  }

  /** Whether a filter or a map of this field reads the value of `field`. */
  public readsField(field: string): boolean {
    const path = `$${field}`;
    return Holds(
      [this.beforeGroup, this.gate, this.accumulators, this.onCollected],
      (text) => text === path || text.startsWith(`${path}.`),
    );
  }

  /** Whether the field has one order ahead of its slices, so it can rank the rows before the `$group`. */
  public get leadingOrder(): boolean {
    return this.orders.length === 1;
  }

  public add(stage: Document) {
    const [operator] = Single(stage);
    if (this.accumulators) {
      if (!ROW_STAGES.has(operator)) {
        Refuse(`${Describe(operator)} after a reduction`);
      }
      this.afterGroup.push(stage);
      return;
    }
    if (SLICE_STAGES.has(operator) || this.onCollected.length > 0) {
      this.addToCollected(operator, stage);
      return;
    }
    switch (operator) {
      case "$group":
        return this.reduce(Body(stage, operator));
      case "$match":
        return this.filter(Body(stage, operator));
      case "$sort":
        this.orders.push({
          order: Body(stage, operator),
          at: this.beforeGroup.length,
        });
        return;
      default:
        if (!ROW_STAGES.has(operator)) {
          Refuse(`${Describe(operator)} in a mapper field`);
        }
        if (this.gate === undefined) {
          this.beforeGroup.push(stage);
          return;
        }
        this.writeGate();
        this.beforeGroup.push(this.gateRowStage(stage));
    }
  }

  private addToCollected(operator: string, stage: Document) {
    const isAllowed =
      SLICE_STAGES.has(operator) ||
      ROW_STAGES.has(operator) ||
      operator === "$sort" ||
      stage.$match === NO_ROWS_FILTER;
    if (!isAllowed) {
      Refuse(`${Describe(operator)} after slice or nth`);
    }
    this.onCollected.push(stage);
  }

  private reduce(group: Document) {
    if (group._id !== null) {
      Refuse("a nested group with a non-null key");
    }
    this.accumulators = Object.fromEntries(
      Entries(group).filter(([name]) => name !== "_id"),
    );
  }

  private filter(match: Document) {
    const condition: unknown = match.$expr;
    if (condition === undefined) {
      Refuse("a filter that is not an expression");
    }
    this.gate =
      this.gate === undefined ? condition : { $and: [this.gate, condition] };
  }

  /** Writes the filters on the row, ahead of a stage that may change what they read. */
  private writeGate() {
    if (this.gate !== undefined && this.gate !== this.keep) {
      this.beforeGroup.push({ $addFields: { [this.keepName]: this.gate } });
      this.gate = this.keep;
    }
  }

  private gateRowStage(stage: Document): Document {
    if ("$addFields" in stage) {
      return {
        $addFields: Object.fromEntries(
          Entries(Body(stage, "$addFields")).map(([name, value]) => [
            name,
            { $cond: [this.keep, value, null] },
          ]),
        ),
      };
    }
    if ("$replaceRoot" in stage) {
      const newRoot: unknown = Body(stage, "$replaceRoot").newRoot;
      return {
        $replaceRoot: { newRoot: { $cond: [this.keep, newRoot, "$$ROOT"] } },
      };
    }
    return stage;
  }

  private gated(accumulators: Document): Document {
    if (this.gate === undefined) {
      return accumulators;
    }
    return Object.fromEntries(
      Entries(accumulators).map(([name, accumulator]) => [
        name,
        isDocument(accumulator)
          ? this.gateAccumulator(accumulator)
          : accumulator,
      ]),
    );
  }

  private gateAccumulator(accumulator: Document): Document {
    const [operator, argument] = Single(accumulator);
    if (operator === "$count") {
      return { $sum: { $cond: [this.gate, 1, 0] } };
    }
    return { [operator]: { $cond: [this.gate, argument, "$$REMOVE"] } };
  }

  /** The path of an order key below the field's value, which `getField` prefixes with the field. */
  private keyPath(path: string): string[] {
    if (path === this.field) {
      return [];
    }
    return path.startsWith(`${this.field}.`)
      ? path.slice(this.field.length + 1).split(".")
      : Refuse("an orderBy on a value outside its field");
  }

  /**
   * The field's stages once the mapper is known. With `rankFirst`, the field's one order runs as a
   * `$sort` among its row-wise stages, so the rows reach the `$group` in that order. Otherwise each
   * order copies the values its keys read into the row the field collects, and runs on those copies
   * after the `$group`. A row that is sliced there holds only what the stages behind the slice read.
   * With `inlineGate`, the filters of a reduction run inside its accumulator.
   */
  public finish(rankFirst: boolean, inlineGate: boolean): GroupMapperStages {
    const { beforeGroup, afterGroup, accumulators } = this;
    if (!inlineGate || !accumulators) {
      this.writeGate();
    }
    if (accumulators) {
      return {
        beforeGroup,
        accumulators: this.gated(accumulators),
        afterGroup,
      };
    }
    const names = FieldsReadBeforeWrite(this.field, this.onCollected);
    const element: Document = {
      [this.field]: names
        ? Object.fromEntries(
            names.map((name) => [name, `${this.fieldRef}.${name}`]),
          )
        : this.fieldRef,
    };
    const sorts: Document[] = [];
    const rows = [...beforeGroup];
    for (const [index, { order, at }] of this.orders.entries()) {
      const position = at + rows.length - beforeGroup.length;
      if (rankFirst) {
        rows.splice(position, 0, { $sort: order });
        continue;
      }
      const copy = this.copyOrder(order, `s${index}`);
      rows.splice(position, 0, copy.capture);
      element[`s${index}`] = copy.value;
      sorts.push(copy.sort);
    }
    const isSliced = this.onCollected.length > 0;
    const isWrapped = isSliced || sorts.length > 0;
    const conditions: unknown[] = [];
    if (this.gate !== undefined) {
      conditions.push(this.keep);
    }
    if (isWrapped && !isSliced) {
      conditions.push({ $ne: [{ $type: this.fieldRef }, "missing"] });
    }
    const collected = isWrapped ? element : this.fieldRef;
    const rewrites = isWrapped ? this.collectedStages(sorts) : [];
    if (this.singleElement) {
      rewrites.push({
        $addFields: {
          [this.field]: { $ifNull: [{ $first: this.fieldRef }, null] },
        },
      });
    }
    return {
      beforeGroup: rows,
      accumulators: {
        [this.field]: {
          $push:
            conditions.length > 0
              ? { $cond: [{ $and: conditions }, collected, "$$REMOVE"] }
              : collected,
        },
      },
      afterGroup: rewrites,
    };
  }

  /**
   * The stages of an order that runs after the `$group`: `capture` copies the values `order` ranks
   * on into a temporary of each row, the collected row holds `value` under `name`, and `sort` ranks
   * the collected rows on it.
   */
  private copyOrder(order: Document, name: string) {
    const capture = Temporary("groupsort");
    const keys = Entries(order).map(
      ([path, direction], at): [string[], unknown, string] => [
        this.keyPath(path),
        direction,
        `k${at}`,
      ],
    );
    return {
      capture: {
        $addFields: {
          [capture]: Object.fromEntries(
            keys.map(([path, , key]) => [key, SortCopy(this.fieldRef, path)]),
          ),
        },
      },
      value: `$${capture}`,
      sort: {
        $sort: Object.fromEntries(
          keys.map(([path, direction, key]) => [
            [name, key, ...path].join("."),
            direction,
          ]),
        ),
      },
    };
  }

  /**
   * A slice of the collected rows as an expression, or undefined when `stage` is none or has to run
   * among the `pending` stages: behind a `$sort`, which then ranks only the rows it keeps, or with a
   * negative number, which MongoDB refuses there as in a top-level query. Elsewhere MongoDB 8.0 answers
   * wrong rows for a `$limit` over `$documents`.
   */
  private sliceOf(stage: Document, pending: Document[]): Document | undefined {
    const [operator, count] = Single(stage);
    const previous =
      pending.filter((entry) => !("$skip" in entry)).at(-1) ?? {};
    if (
      !SLICE_STAGES.has(operator) ||
      (IsNumber(count) && (count < 0 || "$sort" in previous))
    ) {
      return undefined;
    }
    const array = this.fieldRef;
    const most = IsNumber(count) ? Math.min(count, MAX_SLICE_COUNT) : count;
    return operator === "$skip"
      ? { $slice: [array, most, { $max: [{ $size: array }, 1] }] }
      : { $slice: [array, most] };
  }

  /**
   * Runs `stages` in a `$lookup` over `$documents` of the collected rows, each held under the name of
   * the field, so a row stage reads it as it reads a row ahead of the `$group`, beside the group's
   * other fields.
   */
  private overRows(stages: Document[]): Document {
    const others = { $unsetField: { field: this.field, input: "$$ROOT" } };
    const besideOthers = stages.some((stage) =>
      ROW_STAGES.has(Single(stage)[0]),
    )
      ? [{ $replaceWith: { $mergeObjects: ["$$others", "$$ROOT"] } }]
      : [];
    return {
      $lookup: {
        let: { rows: this.fieldRef, others },
        pipeline: [
          { $documents: "$$rows" },
          ...besideOthers,
          ...stages,
          { $project: { _id: 0, [this.field]: 1 } },
        ],
        as: this.field,
      },
    };
  }

  /** The stages that order the collected rows by `sorts`, run the stages behind the first slice, and unwrap the rows. */
  private collectedStages(sorts: Document[]): Document[] {
    const array = this.fieldRef;
    const result: Document[] = [];
    let pending = [...sorts];
    const flush = () => {
      if (pending.length > 0) {
        result.push(this.overRows(pending));
        pending = [];
      }
    };
    for (const stage of this.onCollected) {
      const slice = this.sliceOf(stage, pending);
      if (!slice) {
        pending.push(stage);
        continue;
      }
      flush();
      result.push({ $addFields: { [this.field]: slice } });
    }
    flush();
    result.push({
      $addFields: {
        [this.field]: {
          $map: { input: array, in: `$$this.${this.field}` },
        },
      },
    });
    return result;
  }
}

/**
 * The fields whose value a filter or a map of another field reads, such as the average in
 * `rows.filter((row) => row.key("total").gt(rows.avg("total")))`. A field is compiled after the
 * ones it reads, so a read of a later field comes from inside that field's own filter or map.
 */
function FieldsReadByRows(splits: GroupFieldSplit[]): Set<GroupFieldSplit> {
  const read = new Set<GroupFieldSplit>();
  for (const [at, reader] of splits.entries()) {
    for (const [index, split] of splits.entries()) {
      if (split === reader || !reader.readsField(split.field)) {
        continue;
      }
      if (index > at) {
        Refuse("a reduction that reads the row of an enclosing filter or map");
      }
      if (split.readsOrder) {
        Refuse(
          "a filter or a map that reads other rows of its group, which only count, sum, avg, min, max and distinct can answer there",
        );
      }
      read.add(split);
    }
  }
  return read;
}

/**
 * Splits the compiled pipelines of a group mapper's fields around the `$group` they share, so each
 * field's filters, orders and slices apply to that field only. A filter marks the rows it keeps in a
 * temporary flag that gates the field's later row stages and accumulators. When one field alone
 * answers its rows in an order and that order comes before its slices, the order runs as a `$sort`
 * before the `$group`, as a top-level `orderBy` does, and the field collects only its values.
 * Otherwise an order copies the values its keys read (`SortCopy`) into each row the field collects,
 * so the rows its sibling fields read keep their order. After the `$group`, a field's remaining
 * orders, its first slice and every stage behind it run on its rows alone, in a `$lookup` over
 * `$documents` of them or as a `$slice`. A filter or a reduction after a slice, anything but a row
 * stage after a reduction, and a join or a union are refused.
 *
 * Unless a field reads another one, a field reads the rows themselves when it can (`ReadInPlace`),
 * a reduction's filters run inside its accumulator unless a later row stage needs them on the row,
 * and the fields' `$addFields` stages run together, so a field need not copy the row.
 *
 * A reduction that the filter or map of another field reads is not part of the `$group`: a
 * `$setWindowFields` over the rows of each group writes it on every row first. That stage reorders
 * the rows, so it sorts them on `window.sortBy` and no order runs as a `$sort` ahead of it.
 */
export function SplitGroupFields(
  fields: GroupMapperField[],
  root: string,
  window: GroupWindow,
): GroupMapperStages & { inPlace: string[]; windowed: boolean } {
  const splits = fields.map(({ field, pipeline, singleElement }) => {
    const split = new GroupFieldSplit(field, singleElement);
    for (const stage of pipeline) {
      split.add(stage);
    }
    return split;
  });
  const windowed = FieldsReadByRows(splits);
  const ordered = splits.filter((split) => split.readsOrder);
  const rankFirst =
    windowed.size === 0 && ordered.length === 1 && ordered[0]?.leadingOrder
      ? ordered[0]
      : undefined;
  const independent = windowed.size === 0;
  const inPlace: string[] = [];
  const rowStages: Document[][] = [];
  const accumulators: Document = {};
  const afterGroup: Document[] = [];
  for (const split of splits) {
    let stages = split.finish(split === rankFirst, independent);
    if (windowed.has(split)) {
      accumulators[split.field] = { $first: `$${split.field}` };
      rowStages.push([
        ...stages.beforeGroup,
        { $setWindowFields: { ...window, output: stages.accumulators } },
        ...stages.afterGroup,
      ]);
      continue;
    }
    const direct = independent && ReadInPlace(split.field, stages, root);
    if (direct) {
      stages = direct;
      inPlace.push(split.field);
    }
    rowStages.push(stages.beforeGroup);
    Object.assign(accumulators, stages.accumulators);
    afterGroup.push(...stages.afterGroup);
  }
  return {
    beforeGroup: independent ? JoinRowStages(rowStages) : rowStages.flat(),
    accumulators,
    afterGroup,
    inPlace,
    windowed: !independent,
  };
}
