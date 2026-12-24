import type { Document } from "mongodb";

import {
  type GroupMapperStages,
  Holds,
  JoinRowStages,
  ReadInPlace,
} from "./group-rows";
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
 * A step that orders or slices the rows a field collected. `at` is the length of the field's
 * row-wise stages when the order came, so the order reads the field's value as it was then.
 */
type ArrayStep =
  | { kind: "sort"; order: Document; at: number }
  | {
      kind: "slice";
      operator: "$skip" | "$limit";
      stage: Document;
      constant: boolean;
    };

/**
 * One step on a field's array of rows after the `$group`: a `stage` that runs in a `$lookup` over
 * `$documents` of the rows, or a `rewrite` expression of the array.
 */
type ArrayOperation = { stage: Document } | { rewrite: Document };

const ROW_STAGES = new Set([
  "$addFields",
  "$replaceRoot",
  "$project",
  "$unset",
  "$lookup",
]);

const STAGE_NAMES = new Map([
  ["$group", "a reduction"],
  ["$match", "a filter"],
  ["$sort", "an orderBy"],
  ["$skip", "a slice or nth"],
  ["$limit", "a slice or nth"],
  ["$unwind", "a join"],
  ["$unionWith", "a union"],
]);

const VALUE = "v";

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

/** Walks the compiled stages of one mapper field and sorts each to its place around the `$group`. */
class GroupFieldSplit {
  private readonly keepName = Temporary("groupkeep");
  private readonly keep = `$${this.keepName}`;
  private readonly fieldRef: string;
  /** The filters of the field so far: an expression, or `keep` once a stage wrote it on the row. */
  private gate?: unknown;
  private sliced = false;
  private readonly steps: ArrayStep[] = [];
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
      [this.beforeGroup, this.gate, this.accumulators],
      (text) => text === path || text.startsWith(`${path}.`),
    );
  }

  /** Whether the only order of the field comes before its slices, so it can rank the rows before the `$group`. */
  public get leadingOrder(): boolean {
    const orders = this.steps.filter((step) => step.kind === "sort");
    return orders.length === 1 && this.steps[0]?.kind === "sort";
  }

  public add(stage: Document) {
    const [operator, value] = Single(stage);
    if (this.accumulators) {
      if (!ROW_STAGES.has(operator)) {
        Refuse(`${Describe(operator)} after a reduction`);
      }
      this.afterGroup.push(stage);
      return;
    }
    switch (operator) {
      case "$group":
        return this.reduce(Body(stage, operator));
      case "$match":
        return this.filter(Body(stage, operator));
      case "$sort":
        this.steps.push({
          kind: "sort",
          order: Body(stage, operator),
          at: this.beforeGroup.length,
        });
        return;
      case "$skip":
      case "$limit":
        this.steps.push({
          kind: "slice",
          operator: operator === "$skip" ? "$skip" : "$limit",
          stage,
          constant: IsNumber(value),
        });
        this.sliced = true;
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

  private reduce(group: Document) {
    if (group._id !== null) {
      Refuse("a nested group with a non-null key");
    }
    if (this.sliced) {
      Refuse("a reduction after slice or nth");
    }
    this.accumulators = Object.fromEntries(
      Entries(group).filter(([name]) => name !== "_id"),
    );
  }

  private filter(match: Document) {
    if (this.sliced) {
      Refuse("a filter after slice or nth");
    }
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
   * after the `$group`. With `inlineGate`, the filters of a reduction run inside its accumulator.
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
    const element: Document = { [VALUE]: this.fieldRef };
    const operations: ArrayOperation[] = [];
    const rows = [...beforeGroup];
    for (const [index, step] of this.steps.entries()) {
      if (step.kind === "slice") {
        operations.push(this.slice(step));
        continue;
      }
      const at = step.at + rows.length - beforeGroup.length;
      if (rankFirst) {
        rows.splice(at, 0, { $sort: step.order });
        continue;
      }
      const copy = this.copyOrder(step.order, `s${index}`);
      rows.splice(at, 0, copy.capture);
      element[`s${index}`] = copy.value;
      operations.push({ stage: copy.sort });
    }
    const copies = Object.keys(element).length > 1;
    const conditions: unknown[] = [];
    if (this.gate !== undefined) {
      conditions.push(this.keep);
    }
    if (copies) {
      conditions.push({ $ne: [{ $type: this.fieldRef }, "missing"] });
    }
    const collected = copies ? element : this.fieldRef;
    const rewrites: Document[] = [];
    if (operations.length > 0) {
      rewrites.push(...this.arrayStages(operations, copies));
    }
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
   * A slice whose count is a number runs as the `$skip` or `$limit` stage it compiled to, so it
   * reads the count as a top-level query does. A count computed per group, such as the group key,
   * slices the array with `$slice`, since those stages take only a constant.
   */
  private slice(step: Extract<ArrayStep, { kind: "slice" }>): ArrayOperation {
    const { operator, stage, constant } = step;
    if (constant) {
      return { stage };
    }
    const count: unknown = ownEntry(stage, operator);
    const array = this.fieldRef;
    return {
      rewrite:
        operator === "$skip"
          ? { $slice: [array, count, { $max: [{ $size: array }, 1] }] }
          : { $slice: [array, count] },
    };
  }

  /**
   * Runs the field's orders and slices on its array of rows, each row as `{ v: row }` unless it
   * carries order copies. Consecutive stages share one `$lookup` over `$documents` of the rows.
   */
  private arrayStages(
    operations: ArrayOperation[],
    copies: boolean,
  ): Document[] {
    const array = this.fieldRef;
    const result: Document[] = copies
      ? []
      : [
          {
            $addFields: {
              [this.field]: {
                $map: { input: array, in: { [VALUE]: "$$this" } },
              },
            },
          },
        ];
    let stages: Document[] = [];
    const flush = () => {
      if (stages.length > 0) {
        result.push({
          $lookup: {
            let: { rows: array },
            pipeline: [{ $documents: "$$rows" }, ...stages],
            as: this.field,
          },
        });
        stages = [];
      }
    };
    for (const operation of operations) {
      if ("stage" in operation) {
        stages.push(operation.stage);
        continue;
      }
      flush();
      result.push({ $addFields: { [this.field]: operation.rewrite } });
    }
    flush();
    result.push({
      $addFields: {
        [this.field]: { $map: { input: array, in: `$$this.${VALUE}` } },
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
 * orders and its slices run in a `$lookup` over `$documents` of its rows. A filter or a reduction
 * after a slice, anything but a row stage after a reduction, and a join or a union are refused.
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
