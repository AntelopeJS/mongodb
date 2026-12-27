import type { Document } from "mongodb";
import type { ValueProxyOrValue } from "@antelopejs/interface-database";
import type {
  IndexKeys,
  QueryStage,
} from "@antelopejs/interface-database/common";

import { type DecodingContext, HasValue, Temporary } from "./utils";
import type { ExternalCollection } from "./external-descriptor";
import { DecodeFunction, DecodeValue, IsConstantValue } from "./expression";
import {
  NativeFilter,
  NormalizingStages,
  ComparesNatively,
  SortsNatively,
} from "./external-read";
import {
  KeyGetMatch,
  KeyRange,
  KeysFilter,
  LookupCandidates,
  NumericReduction,
  RunsOnRawDocuments,
} from "./external-selection";
import { ExternalMapperRefusal } from "./external-refusals";

/** The fields a `$lookup` compares, and the one it writes. */
interface LookupFields {
  localField: string;
  foreignField: string;
  as: string;
}

const SINGLE_FIELD = 1;
const ROW_RESULTS = new Set(["table", "selection", "stream"]);
const NOT_NATIVE = new Error("the filter reads a subquery");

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
  ) {}

  public get isRaw(): boolean {
    return !this.isNormalized;
  }

  public normalize() {
    if (!this.isNormalized) {
      this.isNormalized = true;
      this.pipeline.push(...NormalizingStages(this.collection));
    }
  }

  /** The values an update writes; an update computed from the row is refused. */
  public updateValue(stage: QueryStage<"update">): object {
    if (stage.options.by === "function") {
      throw ExternalMapperRefusal(this.collection);
    }
    return stage.args[0];
  }

  /** Marks the rows as consumed by a reduction, after which nothing is normalized. */
  public reduced() {
    this.isNormalized = true;
  }

  public beforeStage(stage: QueryStage) {
    if (!RunsOnRawDocuments(stage)) {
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
    this.pipeline.push({
      $match: KeyGetMatch(this.collection, key, decoded),
    });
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
    this.pipeline.push({ $match: native });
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
      this.pipeline.push({ $match: range });
      return true;
    }
    if (!ComparesNatively(this.collection, field)) {
      this.normalize();
    }
    return false;
  }

  private async nativeFilter(
    predicate: QueryStage<"func">,
  ): Promise<Document | undefined> {
    const subquery = this.context.subquery;
    this.context.subquery = () => {
      throw NOT_NATIVE;
    };
    try {
      const compiled = await DecodeFunction(predicate, this.context, [
        "$$ROOT",
      ]);
      return NativeFilter(this.collection, compiled);
    } catch (error) {
      if (error === NOT_NATIVE) {
        return undefined;
      }
      throw error;
    } finally {
      this.context.subquery = subquery;
    }
  }

  /** Pushes a filter's native match and answers true, or normalizes and answers false. */
  public async filter(predicate: QueryStage<"func">): Promise<boolean> {
    if (this.isRaw) {
      const native = await this.nativeFilter(predicate);
      if (native) {
        this.pipeline.push({ $match: native });
        return true;
      }
    }
    this.normalize();
    return false;
  }

  public orderBy(fields: string[]) {
    if (!SortsNatively(this.collection, fields)) {
      this.normalize();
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
    if (!this.isRaw || !isNumberField) {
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
