import assert from "node:assert";
import type { Document } from "mongodb";
import { IsValueProxy } from "@antelopejs/interface-database";
import {
  IsQueryStage,
  type QueryStage,
  type QueryValue,
} from "@antelopejs/interface-database/common";

import { GetIndex } from "./schema";
import { ArrayLookup, ArrayQueryLookup } from "./array-lookup";
import { NestedStages } from "./index-hints";
import { type GroupMapperField, SplitGroupFields } from "./group-field";
import {
  type ArgumentProvider,
  type DecodedOperand,
  type DecodingContext,
  DefaultConstant,
  DefaultExpression,
  hasKey,
  HasValue,
  isCallable,
  isString,
  ReadField,
  Temporary,
} from "./utils";
import {
  DecodeFunction,
  DecodeLiteralValue,
  DecodeValue,
  IsConstantValue,
  isPlainObject,
} from "./expression";
import { PipelineCore, type PipelineSource } from "./pipeline-core";

/** Decodes a subquery into the pipeline of the table it reads, or undefined when it reads none. */
export type TableReader = (
  stages: QueryStage[],
  context: DecodingContext,
) => Promise<AggregationPipeline | undefined>;

/** The stages after which the keys of an earlier `orderBy` still break the ties of the next one. */
const KEEPS_SORT = new Set(["orderBy", "filter", "group"]);

/** The stages that keep, order or complete the documents of a table one by one. */
const ROW_BY_ROW_STAGES = new Set([
  "$match",
  "$sort",
  "$lookup",
  "$project",
  "$unset",
]);

/** `value` written through `$let`, so `$addFields` replaces a field instead of merging an object literal into it. */
function AsWhole(value: DecodedOperand): Document {
  return { $let: { vars: {}, in: value } };
}

function buildRightStages(
  stage: QueryStage<"union" | "join" | "lookup">,
): QueryStage[] {
  return stage.args[0].build();
}

/** The stages that rewrite the root of a pipeline, including those that decode another stream into it. */
export class AggregationPipeline extends PipelineCore {
  /** The index to read the rows through, when MongoDB may pick a slower one. */
  public hint?: Document;
  protected pendingUnset: string[] = [];
  private readonly readTable: TableReader;

  public constructor(source: PipelineSource, readTable: TableReader) {
    super(source);
    this.readTable = readTable;
  }

  /**
   * Decodes an argument query over the rows of this pipeline's table into the field `wrappedObject`
   * of a compound document, so its indexes resolve on this pipeline's table.
   */
  private async decodeArgument(
    stages: QueryStage[],
    context: DecodingContext,
    wrappedObject: string,
  ): Promise<AggregationPipeline> {
    assert(stages[0]?.stage === "arg", "Invalid query");
    const argRef = String(stages[0].args[0]);
    const query = new AggregationPipeline(
      {
        schemaId: this.schemaId,
        tableName: this.tableName,
        collection: argRef,
        initialFilter: [],
        isChangeStream: false,
        context,
      },
      this.readTable,
    );
    query.wrappedObject = wrappedObject;
    query.inCompoundObject = true;
    await query.addStages(stages.slice(1));
    return query;
  }

  public async addStages(stages: QueryStage[]) {
    const oldSubquery = this.context.subquery;
    this.context.subquery = async (subQuery, scope) => {
      const tmp = Temporary("join");
      const tmpRoot = Temporary("parentRoot");
      const getStage = subQuery.find(
        (s) => s.stage === "get" || s.stage === "getAll",
      );
      const fkExpr = getStage?.args?.[0]
        ? await DecodeValue(getStage.args[0], scope)
        : null;
      const element = isString(fkExpr) ? fkExpr : "";
      const source = scope.mapVarSources.get(element);
      const isWholeRow = subQuery.at(-1) === getStage;
      const rightScope = scope.withRoot(`$$${tmpRoot}`);
      if (!isWholeRow) {
        rightScope.mapVarSources.delete(element);
      }
      const rightStream = await this.readTable(subQuery, rightScope);
      assert(rightStream, "Subquery must read a table");

      this.pendingUnset.push(tmp);
      if (source && getStage && isWholeRow) {
        const plan = ArrayLookup(rightStream, getStage, element, source, tmp);
        this.pipeline.push(plan.stage);
        return plan.match;
      }

      let resultField: Document | string = rightStream.valueIn(tmp);
      if (source) {
        const plan = ArrayQueryLookup(
          rightStream,
          element,
          source,
          tmpRoot,
          tmp,
        );
        this.pipeline.push(plan.stage);
        resultField = plan.match;
      } else {
        this.pipeline.push({
          $lookup: {
            from: rightStream.collection,
            let: { [tmpRoot]: "$$ROOT" },
            pipeline: NestedStages(rightStream),
            as: tmp,
          },
        });
      }
      if (rightStream.singleElement) {
        const first = { $first: resultField };
        const none = rightStream.emptyAnswer() ?? null;
        return { $ifNull: [first, none === null ? null : { $literal: none }] };
      }
      return resultField;
    };
    try {
      for (const stage of stages) {
        const stageCallback: `stage_${string}` = `stage_${stage.stage}`;
        if (!hasKey(this, stageCallback)) {
          throw new Error(`Unimplemented stage: ${stage.stage}`);
        }
        const callback = this[stageCallback];
        if (!isCallable(callback)) {
          continue;
        }
        if (!KEEPS_SORT.has(stage.stage)) {
          this.currentSort = undefined;
        }
        await callback.apply(this, [stage]);
        this.rowDefault = this.defaultAfter(stage);
      }
    } finally {
      this.context.subquery = oldSubquery;
    }
  }

  /** The default of a missing row once `stage` has run: only a field of a constant one is known without the row. */
  private defaultAfter(stage: QueryStage): QueryValue {
    if (!this.singleElement) {
      return undefined;
    }
    if (IsQueryStage(stage, "default")) {
      const [value] = stage.args;
      return this.rowDefault ?? (IsConstantValue(value) ? value : undefined);
    }
    if (!IsQueryStage(stage, "key")) {
      return undefined;
    }
    const [name, fallback] = stage.args;
    const row = this.rowDefault;
    const field = isPlainObject(row) && isString(name) ? row[name] : undefined;
    return field ?? fallback;
  }

  /** Writes `val` as the row's value. */
  private setRoot(val: DecodedOperand) {
    if (this.wrappedObject) {
      this.pipeline.push({
        $addFields: { [this.wrappedObject]: AsWhole(val) },
      });
    } else {
      this.pipeline.push({
        $replaceRoot: { newRoot: { [this.makeWrapped()]: val } },
      });
    }
  }

  protected async stage_key(stage: QueryStage<"key">) {
    const name: unknown = stage.args[0];
    const field = IsValueProxy(name)
      ? await DecodeValue(name, this.context)
      : undefined;
    const defaultValue = stage.args[1];
    const read = (root: string) =>
      DefaultConstant(
        IsValueProxy(name)
          ? { $getField: { field, input: root } }
          : ReadField(root, String(name)),
        defaultValue,
      );

    this.resultType = "stream";

    if (this.isChangeStream) {
      this.pipeline.push({
        $addFields: {
          fullDocument: read("$fullDocument"),
          fullDocumentBeforeChange: read("$fullDocumentBeforeChange"),
        },
      });
    } else {
      this.setRoot(read(this.getRoot()));
    }
    return this;
  }

  protected async stage_default(stage: QueryStage<"default">) {
    const defaultValue: unknown =
      stage.args[0] === undefined
        ? undefined
        : await DecodeLiteralValue(stage.args[0], this.context);
    if (this.isChangeStream) {
      this.pipeline.push({
        $addFields: {
          fullDocument: DefaultExpression(`$fullDocument`, defaultValue),
          fullDocumentBeforeChange: DefaultExpression(
            `$fullDocumentBeforeChange`,
            defaultValue,
          ),
        },
      });
    } else if (this.wrappedObject) {
      this.setRoot(DefaultExpression(`$${this.wrappedObject}`, defaultValue));
    }
    return this;
  }

  /** Drops the fields the reads of other tables added: beside the row's value, and inside one that merged the row. */
  private flushPendingUnset() {
    const { wrappedObject } = this;
    if (this.pendingUnset.length > 0) {
      const merged = wrappedObject
        ? this.pendingUnset.map((field) => `${wrappedObject}.${field}`)
        : [];
      this.pipeline.push({ $unset: [...this.pendingUnset, ...merged] });
      this.pendingUnset = [];
    }
  }

  protected override async stage_filter(stage: QueryStage<"filter">) {
    await super.stage_filter(stage);
    this.flushPendingUnset();
    return this;
  }

  protected async stage_map(stage: QueryStage<"map">) {
    const runmap = (root: string) =>
      DecodeFunction(stage.args[0], this.context, [root]);

    if (this.isChangeStream) {
      this.pipeline.push({
        $addFields: {
          fullDocument: AsWhole(await runmap("$fullDocument")),
          fullDocumentBeforeChange: AsWhole(
            await runmap("$fullDocumentBeforeChange"),
          ),
        },
      });
    } else {
      const root = this.getRoot();
      this.setRoot(await runmap(root));
      this.flushPendingUnset();
    }
    return this;
  }

  protected async stage_union(stage: QueryStage<"union">) {
    assert(!this.isChangeStream, "Union not supported in change streams");
    const rightStream = await this.readTable(
      buildRightStages(stage),
      this.context,
    );
    assert(rightStream, "Union must read a table");

    if (this.wrappedObject !== rightStream.wrappedObject) {
      if (!this.wrappedObject) {
        this.wrappedObject = rightStream.wrappedObject;
        this.setRoot("$$ROOT");
      } else {
        const root = rightStream.getRoot();
        rightStream.wrappedObject = this.wrappedObject;
        rightStream.setRoot(root);
      }
    }

    this.pipeline.push({
      $unionWith: {
        coll: rightStream.collection,
        pipeline: NestedStages(rightStream),
      },
    });
  }

  protected async stage_join(stage: QueryStage<"join">) {
    assert(!this.isChangeStream, "Join not supported in change streams");
    const { innerOnly } = stage.options;
    const rightStream = await this.readTable(
      buildRightStages(stage),
      this.context,
    );
    const [, predicate, mapper] = stage.args;
    assert(rightStream, "Join must read a table");
    const root = this.getRoot();
    const tmp = Temporary("join");
    this.pipeline.push(
      {
        $lookup: {
          from: rightStream.collection,
          let: { [tmp]: root },
          pipeline: [
            ...rightStream.pipeline,
            {
              $match: {
                $expr: await DecodeFunction(predicate, this.context, [
                  `$$${tmp}`,
                  rightStream.getRoot(),
                ]),
              },
            },
          ],
          as: tmp,
        },
      },
      {
        $unwind: {
          path: `$${tmp}`,
          preserveNullAndEmptyArrays: !innerOnly,
        },
      },
      {
        $addFields: {
          [tmp]: { $ifNull: [rightStream.valueIn(tmp), null] },
        },
      },
    );
    this.pendingUnset.push(tmp);
    this.setRoot(await DecodeFunction(mapper, this.context, [root, `$${tmp}`]));
    this.flushPendingUnset();
    return this;
  }

  protected async stage_lookup(stage: QueryStage<"lookup">) {
    assert(!this.isChangeStream, "Lookup not supported in change streams");
    const rightStream = await this.readTable(
      buildRightStages(stage),
      this.context,
    );
    assert(rightStream, "Lookup must read a table");

    const { otherKey } = stage.options;
    const localField = this.getField(stage.options.localKey);
    const tmp = Temporary("lookup");
    const matches = rightStream.valueIn(tmp);
    this.pipeline.push(
      ...(rightStream.selectsStoredRows()
        ? this.matchStoredRows(rightStream, localField, otherKey, tmp)
        : this.matchAnsweredRows(rightStream, localField, otherKey, tmp)),
      {
        $addFields: {
          [localField]: {
            $cond: [
              { $isArray: `$${localField}` },
              matches,
              { $arrayElemAt: [matches, 0] },
            ],
          },
          [tmp]: "$$REMOVE",
        },
      },
    );
    return this;
  }

  /** Whether the stages keep or drop each stored document by itself, so a match may run ahead of them. */
  private selectsStoredRows(): boolean {
    return (
      !this.wrappedObject &&
      this.pipeline.every((stage) =>
        Object.keys(stage).every((name) => ROW_BY_ROW_STAGES.has(name)),
      )
    );
  }

  /** The stages that write to `as` the documents of `right` whose stored key the local one names, through an index. */
  protected matchStoredRows(
    right: AggregationPipeline,
    localField: string,
    foreignField: string,
    as: string,
  ): Document[] {
    return [
      {
        $lookup: {
          from: right.collection,
          localField,
          foreignField,
          as,
          pipeline: [HasValue(foreignField), ...right.pipeline],
        },
      },
    ];
  }

  /** The stages that write to `as` the rows `right` answers whose key the local one names. */
  private matchAnsweredRows(
    right: AggregationPipeline,
    localField: string,
    otherKey: string,
    as: string,
  ): Document[] {
    const keys = Temporary("keys");
    const local = `$${localField}`;
    const key = right.getField(otherKey);
    return [
      {
        $lookup: {
          from: right.collection,
          let: { [keys]: { $cond: [{ $isArray: local }, local, [local]] } },
          pipeline: [
            ...right.pipeline,
            HasValue(key),
            { $match: { $expr: { $in: [`$${key}`, `$$${keys}`] } } },
          ],
          as,
        },
      },
    ];
  }

  protected async stage_group(stage: QueryStage<"group">) {
    const root = this.getRoot();
    const sorted = Object.entries(this.currentSort?.$sort ?? {});
    this.currentSort = undefined;
    const order = Temporary("grouporder");
    const group = Temporary("group");
    const indexId = stage.options.index;
    const index = GetIndex(this.schemaId, this.tableName, indexId);
    const indexFields = index.fields ?? [indexId];

    let groupKey: string | Record<string, string>;
    if (indexFields.length === 1) {
      groupKey = `$${group}`;
    } else {
      const groupKeyObj: Record<string, string> = {};
      for (const field of indexFields) {
        groupKeyObj[field] = `$${group}.${field}`;
      }
      groupKey = groupKeyObj;
    }

    const groupSetup =
      indexFields.length === 1
        ? `$${this.getField(indexFields[0])}`
        : Object.fromEntries(
            indexFields.map((field) => [field, `$${this.getField(field)}`]),
          );
    const setupStage: Document = {
      [group]: groupSetup,
    };
    const setupAt = this.pipeline.length;
    const groupStage: Document = {
      _id: groupKey,
      [group]: { $first: `$${group}` },
    };
    const fields: GroupMapperField[] = [];
    const pipelineInserter: ArgumentProvider = async (stages, scope) => {
      const tmp = Temporary("groupstream");
      const subquery = await this.decodeArgument(stages, scope, tmp);
      fields.push({
        field: tmp,
        pipeline: subquery.pipeline,
        singleElement: subquery.singleElement,
      });
      setupStage[tmp] = root;
      return `$${tmp}`;
    };
    const result = await DecodeFunction(stage.args[0], this.context, [
      pipelineInserter,
      `$${group}`,
    ]);
    const split = SplitGroupFields(fields, root, {
      partitionBy: { k: { $ifNull: [groupKey, null] } },
      ...(sorted.length > 0 && {
        sortBy: Object.fromEntries(
          sorted.map(([, direction], at) => [`${order}.k${at}`, direction]),
        ),
      }),
    });
    for (const field of split.inPlace) {
      delete setupStage[field];
    }
    if (split.windowed && sorted.length > 0) {
      setupStage[order] = Object.fromEntries(
        sorted.map(([path], at) => [`k${at}`, `$${path}`]),
      );
    }
    const keepsRow = this.wrappedObject || split.inPlace.length > 0;
    this.pipeline.splice(setupAt, 0, {
      [keepsRow ? "$addFields" : "$project"]: setupStage,
    });
    Object.assign(groupStage, split.accumulators);
    this.pipeline.push(
      ...split.beforeGroup,
      { $group: groupStage },
      ...split.afterGroup,
    );
    this.setRoot(result);
    return this;
  }
}
