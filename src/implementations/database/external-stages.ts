import type { Document } from "mongodb";
import type { ValueProxyOrValue } from "@antelopejs/interface-database";
import {
  type IndexKeys,
  type QueryStage,
  UpdatesByFunction,
} from "@antelopejs/interface-database/common";

import {
  type DecodingContext,
  HasValue,
  PRIMARY_KEY,
  Temporary,
} from "./utils";
import type { ExternalCollection } from "./external-descriptor";
import { DecodeFunction, DecodeValue, IsConstantValue } from "./expression";
import { StoredBounds } from "./external-bounds";
import {
  type BsonValue,
  NativeFilter,
  NormalizingStages,
  ComparesNatively,
  SortsNatively,
  KeyExpression,
} from "./external-read";
import {
  KeyGetMatch,
  KeyRange,
  KeysFilter,
  LookupCandidates,
  NumericReduction,
} from "./external-selection";
import { ExternalMapperRefusal } from "./external-refusals";
import type { LookupFields } from "./index-hints";

const SINGLE_FIELD = 1;
const ROW_RESULTS = new Set(["table", "selection", "stream"]);
const NOT_NATIVE = new Error("the filter reads a subquery");

/**
 * The stages that run on an external collection's raw documents when they come before every
 * other: each decides for itself whether it needs the normalized row first.
 */
const RAW_STAGES = new Set([
  "get",
  "getAll",
  "between",
  "filter",
  "orderBy",
  "slice",
  "nth",
  "count",
  "sum",
  "avg",
  "min",
  "max",
  "insert",
  "update",
  "replace",
  "delete",
]);

/**
 * The stages of a read on an external collection, over the query's own pipeline: those that come
 * first run on the raw documents, so indexes serve them, and the one normalizing projection goes in
 * before the first stage that needs the declared row.
 */
export class ExternalStages {
  private isNormalized = false;

  public constructor(
    public readonly collection: ExternalCollection,
    private readonly pipeline: Document[],
    private readonly context: DecodingContext,
  ) {
    context.reads.hasObjectKeys ||= collection.key === "object";
  }

  public normalize() {
    if (!this.isNormalized) {
      this.isNormalized = true;
      this.pipeline.push(...NormalizingStages(this.collection));
    }
  }

  /**
   * Has `push` add stages that compare or sort the `_id` as the collection stores it. A normalized
   * row holds the text of its `_id`, which is converted back ahead of them and restored behind.
   */
  public onStoredKey(push: () => void) {
    const { key } = this.collection;
    if (!this.isNormalized || !key) {
      push();
      return;
    }
    const rendered = Temporary("rendered");
    this.pipeline.push({
      $set: {
        [rendered]: `$${PRIMARY_KEY}`,
        [PRIMARY_KEY]: KeyExpression(key, `$${PRIMARY_KEY}`),
      },
    });
    push();
    this.pipeline.push(
      { $set: { [PRIMARY_KEY]: `$${rendered}` } },
      { $unset: rendered },
    );
  }

  private matchKey(match: Document) {
    this.onStoredKey(() => this.pipeline.push({ $match: match }));
  }

  /** The values an update writes; an update computed from the row is refused. */
  public updateValue(stage: QueryStage<"update">): object {
    if (UpdatesByFunction(stage)) {
      throw ExternalMapperRefusal(this.collection);
    }
    return stage.args[0];
  }

  /** Marks the rows as consumed by a reduction, after which nothing is normalized. */
  public reduced() {
    this.isNormalized = true;
  }

  public beforeStage(stage: QueryStage) {
    if (!RAW_STAGES.has(stage.stage)) {
      this.normalize();
    }
  }

  /** Ends a read on normalized rows, unless a reduction already consumed them. */
  public finish(resultType: string) {
    if (ROW_RESULTS.has(resultType)) {
      this.normalize();
    }
  }

  public async get(key: ValueProxyOrValue<string>) {
    const decoded = IsConstantValue(key)
      ? undefined
      : await DecodeValue(key, this.context);
    this.matchKey(KeyGetMatch(this.collection, key, decoded));
  }

  /** Pushes `getAll`'s native match and answers true, or normalizes and answers false. */
  public getAll(fields: string[], keys: IndexKeys): boolean {
    const native =
      fields.length === SINGLE_FIELD
        ? KeysFilter(this.collection, fields[0], keys)
        : undefined;
    if (!native) {
      this.normalize();
      return false;
    }
    if (fields[0] === PRIMARY_KEY) {
      this.matchKey(native);
    } else {
      this.pipeline.push({ $match: native });
    }
    return true;
  }

  /** Pushes `between`'s native match and answers true, or leaves the range to the owned stage. */
  public between(field: string, stage: QueryStage<"between">): boolean {
    const range = KeyRange(
      this.collection,
      field,
      stage.args[0],
      stage.args[1],
    );
    if (range) {
      this.matchKey(range);
      return true;
    }
    if (!ComparesNatively(this.collection, field)) {
      const [low, high] = stage.args;
      if (IsConstantValue(low) && IsConstantValue(high)) {
        const stored = `$$ROOT.${field}`;
        this.narrow({
          $and: [
            { $gte: [stored, { $literal: low }] },
            { $lt: [stored, { $literal: high }] },
          ],
        });
      }
      this.normalize();
    }
    return false;
  }

  /** Reads fewer documents ahead of a filter that is checked on the normalized rows. */
  private narrow(filter: BsonValue) {
    const bounds = !this.isNormalized && StoredBounds(this.collection, filter);
    if (bounds) {
      this.pipeline.push({ $match: { $expr: bounds } });
    }
  }

  /** The filter as an expression on the row, undefined when it reads a subquery. */
  private async compiledFilter(
    predicate: QueryStage<"func">,
  ): Promise<BsonValue> {
    const subquery = this.context.subquery;
    this.context.subquery = () => {
      throw NOT_NATIVE;
    };
    try {
      return await DecodeFunction(predicate, this.context, ["$$ROOT"]);
    } catch (error) {
      if (error === NOT_NATIVE) {
        return undefined;
      }
      throw error;
    } finally {
      this.context.subquery = subquery;
    }
  }

  /** Pushes a filter's native match and answers true, or narrows the documents, normalizes and answers false. */
  public async filter(predicate: QueryStage<"func">): Promise<boolean> {
    if (!this.isNormalized) {
      const compiled = await this.compiledFilter(predicate);
      const native = NativeFilter(this.collection, compiled);
      if (native) {
        this.pipeline.push({ $match: native });
        return true;
      }
      this.narrow(compiled);
    }
    this.normalize();
    return false;
  }

  /** Has `push` sort the rows on `fields`: number keys, whose texts sort otherwise, as numbers. */
  public orderBy(fields: string[], push: () => void) {
    if (!SortsNatively(this.collection, fields)) {
      this.normalize();
    }
    if (this.collection.key === "number") {
      this.onStoredKey(push);
    } else {
      push();
    }
  }

  public count(stage: QueryStage<"count">) {
    if (stage.options.field) {
      this.normalize();
    }
  }

  /**
   * Reduces a declared number field over its native values, converting the one result, and
   * answers true; a sum of Decimal128 stays exact until then. Anything else normalizes first.
   */
  public reduce(
    stage: QueryStage<"sum" | "avg" | "min" | "max">,
    operator: string,
    wrapped: () => string,
  ): boolean {
    const { field } = stage.options;
    const isNumberField =
      field !== undefined && this.collection.fields[field]?.kind === "number";
    if (this.isNormalized || !isNumberField) {
      this.normalize();
      return false;
    }
    this.pipeline.push(...NumericReduction(field, operator, wrapped()));
    this.reduced();
    return true;
  }
}

/**
 * The stages that write to `as` the documents of another external collection the local field names:
 * the local value converted the way the other side stores it, matched natively, then `pipeline`.
 */
export function MatchExternalRows(
  other: ExternalCollection,
  pipeline: Document[],
  { localField, foreignField, as }: LookupFields,
): Document[] {
  const candidates = Temporary("candidates");
  return [
    {
      $set: {
        [candidates]: LookupCandidates(other, foreignField, `$${localField}`),
      },
    },
    {
      $lookup: {
        from: other.collection,
        localField: candidates,
        foreignField,
        as,
        pipeline: [HasValue(foreignField), ...pipeline],
      },
    },
    { $unset: candidates },
  ];
}
