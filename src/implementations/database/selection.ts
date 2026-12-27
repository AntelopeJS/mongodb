import assert from "node:assert";
import type { AnyBulkWriteOperation, Collection, Document } from "mongodb";
import { v4 as uuidv4 } from "uuid";
import { CROSS_INSTANCE } from "@antelopejs/interface-database/schema";
import {
  UpdatesByFunction,
  type IndexKeys,
  type QueryStage,
} from "@antelopejs/interface-database/common";

import { IsExternal } from "../../config";
import { GetCollection } from "../../connection";
import { SchemaInitialized } from "../../schema-initialization";
import { TimeLimit } from "./external-probe";
import { RenderOutput } from "./external-read";
import { ExternalTarget } from "./external-selection";
import { ExternalStages, MatchExternalRows } from "./external-stages";
import { RunExternalWrite } from "./external-writes";
import { UpsertAll } from "./conflict-upsert";
import { CountOnKeys, RangeBounds } from "./index-bounds";
import { ID_HINT, SearchHint } from "./index-hints";
import {
  buildInitialPipeline,
  type InstanceContext,
  resolveInstanceContext,
} from "./instance-scope";
import { AggregationPipeline } from "./pipeline";
import type { CursorValue, QueryAnswer } from "./pipeline-core";
import {
  DecodeFunction,
  DecodeLiteralValue,
  DecodeValue,
  IsConstantValue,
} from "./expression";
import {
  MatchKeys,
  ResolveIndex,
  type ResolvedIndex,
  SingleIndexField,
  TypedWriteError,
} from "./indexes";
import { FetchFarPage, SortsWithoutId } from "./table-sort";
import {
  DeleteRows,
  ReplaceRows,
  UpdateRows,
  UpdateWithLookups,
} from "./table-writes";
import {
  collectionName,
  type DecodedOperand,
  DecodingContext,
  INSTANCE_FIELD,
  PRIMARY_KEY,
  StageId,
} from "./utils";

const SINGLE_FIELD = 1;
const SINGLE_KEY = 1;
const NO_KEYS_FILTER = { _id: { $in: [] } };

function toKeyTuples(
  index: ResolvedIndex,
  decodedKeys: DecodedOperand,
): unknown[][] {
  const keys = Array.isArray(decodedKeys) ? decodedKeys : [decodedKeys];
  const isSingleTuple =
    keys.length > 0 && keys.every((key) => !Array.isArray(key));
  const tuples = isSingleTuple ? [keys] : keys;
  const { fields } = index;
  return tuples.map((key): unknown[] => {
    assert(
      Array.isArray(key) && key.length === fields.length,
      `Index "${index.indexId}" takes keys of ${fields.length} values ([${fields.join(", ")}])`,
    );
    return key;
  });
}

function identityFilter(doc: Document): Document {
  const id: unknown = doc._id;
  const instance: unknown = doc[INSTANCE_FIELD];
  return { _id: id, [INSTANCE_FIELD]: instance };
}

export class SelectionQuery extends AggregationPipeline {
  private _newValue!: Document | Document[];
  private _updateValue: unknown;
  private updateLookupFields: string[] = [];
  private _conflictMode?: "update" | "replace";
  private constantGetKey: unknown;
  private readonly instance: InstanceContext;
  public readonly instanceId: string | typeof CROSS_INSTANCE | undefined;
  /** The stages of a read on an external instance's collection; undefined on an owned instance. */
  public readonly external?: ExternalStages;

  public constructor(
    schemaId: string,
    instanceId: string | typeof CROSS_INSTANCE | undefined,
    tableName: string,
    isChangeStream: boolean,
    context: DecodingContext,
  ) {
    const external = IsExternal()
      ? ExternalTarget(schemaId, tableName, instanceId, isChangeStream)
      : undefined;
    const instance = external
      ? ({ kind: "cross" } as const)
      : resolveInstanceContext(instanceId);
    super(
      {
        schemaId,
        tableName,
        collection: external?.collection ?? collectionName(schemaId, tableName),
        initialFilter: external
          ? []
          : buildInitialPipeline(instance, isChangeStream),
        isChangeStream,
        needsPreImages:
          !external && isChangeStream && instance.kind === "scoped",
        context,
      },
      ReadTable,
    );
    this.external =
      external && new ExternalStages(external, this.pipeline, context);
    this.options = external ? TimeLimit() : {};
    this.instanceId = instanceId;
    this.instance = instance;
    this.resultType = "table";
  }

  public static async decode(
    stages: QueryStage[],
    context?: DecodingContext,
  ): Promise<SelectionQuery> {
    const [schema] = stages;
    assert(schema?.stage === "schema" && schema.options?.id, "Unknown schema");
    const schemaId = schema.options.id;
    const instanceId = StageId(stages[1]);
    await SchemaInitialized(schemaId);
    assert(
      stages[1].stage === "instance" && stages[2]?.stage === "table",
      "Invalid request",
    );
    const tableName = stages[2].options.id;
    const selection = new SelectionQuery(
      schemaId,
      instanceId,
      tableName,
      stages[stages.length - 1]?.stage === "changes",
      context ?? new DecodingContext(),
    );
    await selection.addStages(stages.slice(3));
    selection.external?.finish(selection.resultType);
    return selection;
  }

  private async insert() {
    if (this.instance.kind === "cross") {
      throw new Error(
        `Insert into '${this.tableName}' requires a specific instance id (CROSS_INSTANCE is read-only)`,
      );
    }
    const collection = await GetCollection(this.collection);
    const documents = this.prepareInsertDocuments();
    const conflictMode = this._conflictMode;
    if (!conflictMode) {
      const res = await collection.insertMany(documents);
      return Object.values(res.insertedIds);
    }
    return this.insertWithConflict(collection, documents, conflictMode);
  }

  private prepareInsertDocuments() {
    assert(this.instance.kind === "scoped");
    const instanceId = this.instance.instanceId;
    return [this._newValue].flat().map((document): Document => {
      const id: unknown = document._id;
      return { ...document, _id: id ?? uuidv4(), [INSTANCE_FIELD]: instanceId };
    });
  }

  private async insertWithConflict(
    collection: Collection,
    documents: Document[],
    conflictMode: "update" | "replace",
  ) {
    const CONFLICT_OPERATIONS = {
      update: (doc: Document): AnyBulkWriteOperation => ({
        updateOne: {
          filter: identityFilter(doc),
          update: [
            {
              $replaceWith: {
                $mergeObjects: ["$$ROOT", { $literal: doc }],
              },
            },
          ],
          upsert: true,
        },
      }),
      replace: (doc: Document): AnyBulkWriteOperation => ({
        replaceOne: {
          filter: identityFilter(doc),
          replacement: doc,
          upsert: true,
        },
      }),
    };
    const operations = documents.map(CONFLICT_OPERATIONS[conflictMode]);
    await UpsertAll(collection, operations);
    const ids: unknown[] = [];
    for (const doc of documents) {
      ids.push(doc._id);
    }
    return ids;
  }

  private async update() {
    const collection = await GetCollection(this.collection);
    const change = {
      $replaceWith: {
        $mergeObjects: [
          "$$ROOT",
          this._updateValue,
          { [INSTANCE_FIELD]: `$${INSTANCE_FIELD}` },
        ],
      },
    };
    return this.updateLookupFields.length > 0
      ? UpdateWithLookups(collection, this, change, this.updateLookupFields)
      : UpdateRows(collection, this, change);
  }

  private async replace() {
    if (this.instance.kind === "cross") {
      throw new Error(
        `Replace on '${this.tableName}' requires a specific instance id (CROSS_INSTANCE would strip the _instance field; use update for cross-instance mutations)`,
      );
    }
    const collection = await GetCollection(this.collection);
    const value = this._newValue;
    assert(!Array.isArray(value), "Replace takes a single document");
    const id: unknown = value._id;
    return ReplaceRows(collection, this, {
      ...value,
      _id: id ?? this.constantGetKey,
      [INSTANCE_FIELD]: this.instance.instanceId,
    });
  }

  private async delete() {
    return DeleteRows(await GetCollection(this.collection), this);
  }

  public async run(): Promise<QueryAnswer> {
    const RUNNERS = new Map<string, () => Promise<QueryAnswer>>([
      ["insert", () => this.insert()],
      ["update", () => this.update()],
      ["replace", () => this.replace()],
      ["delete", () => this.delete()],
    ]);
    const runner = RUNNERS.get(this.resultType);
    if (this.external && RUNNERS.has(this.resultType)) {
      return RunExternalWrite(this.external.collection, {
        kind: this.resultType,
        value: this._newValue,
        pipeline: this.pipeline,
        conflict: this._conflictMode,
      });
    }
    if (runner) {
      return runner().catch((error: unknown) => {
        throw TypedWriteError(this.schemaId, this.tableName, error);
      });
    }
    const result = await this.readRows();
    return this.external ? RenderOutput(result) : result;
  }

  protected override async readOptions(collection: Collection) {
    const hint =
      this.hint ?? (await SearchHint(collection, this, this.instance));
    return { ...this.options, hint };
  }

  protected override cursorValue(row: Document): CursorValue {
    return this.external
      ? RenderOutput(this.rowValue(row))
      : super.cursorValue(row);
  }

  public override async addStages(stages: QueryStage[]) {
    if (!this.external) {
      return super.addStages(stages);
    }
    for (const stage of stages) {
      this.external.beforeStage(stage);
      await super.addStages([stage]);
    }
  }

  protected async stage_get(stage: QueryStage<"get">) {
    assert(this.resultType === "table");
    this.resultType = "selection";
    this.singleElement = true;
    const [key] = stage.args;
    if (this.external) {
      await this.external.get(key);
      return;
    }
    if (IsConstantValue(key)) {
      this.constantGetKey = key;
      this.matchRows((path) => ({ [path(PRIMARY_KEY)]: { $eq: key } }));
      return;
    }
    const value = await DecodeValue(key, this.context);
    this.matchRows((path) => ({
      $expr: { $eq: [`$${path(PRIMARY_KEY)}`, value] },
    }));
  }

  protected async stage_getAll(stage: QueryStage<"getAll">) {
    assert(this.resultType === "table");
    this.resultType = "selection";
    const index = this.resolveQueriedIndex(stage.options?.index);
    const [rawValue] = stage.args;
    if (this.external?.getAll(index.fields, rawValue)) {
      return;
    }
    if (index.fields.length > SINGLE_FIELD) {
      const isConstant = IsConstantValue(rawValue);
      const keys = isConstant
        ? rawValue
        : await DecodeValue(rawValue, this.context);
      const tuples = toKeyTuples(index, keys);
      this.matchRows((path) =>
        this.compoundKeysFilter(index.fields.map(path), tuples, isConstant),
      );
      return;
    }
    const [field] = index.fields;
    const readsIds = field === PRIMARY_KEY && IsConstantValue(rawValue);
    if (readsIds && !this.external && !this.isChangeStream) {
      this.hint = ID_HINT;
    }
    this.matchRows(await this.singleFieldKeysFilter(field, rawValue));
  }

  private async singleFieldKeysFilter(
    field: string,
    rawValue: IndexKeys,
  ): Promise<(path: (field: string) => string) => Document> {
    const isList = Array.isArray(rawValue);
    if (IsConstantValue(rawValue) && !field.startsWith("$")) {
      return (path) =>
        isList
          ? MatchKeys(path(field), rawValue)
          : { [path(field)]: { $eq: rawValue } };
    }
    const value = await DecodeValue(rawValue, this.context);
    const operator = isList ? "$in" : "$eq";
    return (path) => ({ $expr: { [operator]: [`$${path(field)}`, value] } });
  }

  private compoundKeysFilter(
    fields: string[],
    tuples: unknown[][],
    isConstant: boolean,
  ) {
    if (tuples.length === 0) {
      return NO_KEYS_FILTER;
    }
    if (!isConstant) {
      const conditions = tuples.map((tuple) => ({
        $and: fields.map((field, i) => ({ $eq: [`$${field}`, tuple[i]] })),
      }));
      return { $expr: { $or: conditions } };
    }
    const documents = tuples.map((tuple) =>
      Object.fromEntries(fields.map((field, i) => [field, { $eq: tuple[i] }])),
    );
    return documents.length === SINGLE_KEY ? documents[0] : { $or: documents };
  }

  protected async stage_between(stage: QueryStage<"between">) {
    assert(this.resultType === "table");
    this.resultType = "selection";
    const index = this.resolveQueriedIndex(stage.options?.index);
    const field = SingleIndexField(index);
    if (this.external?.between(field, stage)) {
      return;
    }
    const low = await DecodeValue(stage.args[0], this.context);
    const high = await DecodeValue(stage.args[1], this.context);
    this.matchRows((path) => {
      const value = `$${path(field)}`;
      return {
        ...(index.definition && RangeBounds(path(field), ...stage.args)),
        $expr: { $and: [{ $gte: [value, low] }, { $lt: [value, high] }] },
      };
    });
  }

  protected override isCrossInstance(): boolean {
    return !this.external && this.instance.kind === "cross";
  }

  protected override async stage_filter(stage: QueryStage<"filter">) {
    if (await this.external?.filter(stage.args[0])) {
      return this;
    }
    return super.stage_filter(stage);
  }

  protected override endsSortWithId(index: ResolvedIndex): boolean {
    return super.endsSortWithId(index) && !SortsWithoutId(this, index);
  }

  protected override async stage_slice(stage: QueryStage<"slice">) {
    await super.stage_slice(stage);
    this.pipeline.push(...FetchFarPage(this));
  }

  protected override stage_orderBy(stage: QueryStage<"orderBy">) {
    this.external?.orderBy(
      ResolveIndex(this.schemaId, this.tableName, stage.options.index).fields,
    );
    return super.stage_orderBy(stage);
  }

  protected override rowCount(): Document {
    return CountOnKeys(this.pipeline) ?? super.rowCount();
  }

  protected override stage_count(stage: QueryStage<"count">) {
    this.external?.count(stage);
    super.stage_count(stage);
    this.external?.reduced();
  }

  private reduceNatively(
    stage: QueryStage<"sum" | "avg" | "min" | "max">,
    operator: string,
  ): boolean {
    const reduced =
      this.external?.reduce(stage, operator, () => this.makeWrapped()) ?? false;
    this.singleElement ||= reduced;
    return reduced;
  }

  protected override stage_sum(stage: QueryStage<"sum">) {
    if (!this.reduceNatively(stage, "$sum")) {
      return super.stage_sum(stage);
    }
    this.reductionDefault = 0;
    return this;
  }

  protected override stage_avg(stage: QueryStage<"avg">) {
    return this.reduceNatively(stage, "$avg") ? this : super.stage_avg(stage);
  }

  protected override stage_min(stage: QueryStage<"min">) {
    return this.reduceNatively(stage, "$min") ? this : super.stage_min(stage);
  }

  protected override stage_max(stage: QueryStage<"max">) {
    return this.reduceNatively(stage, "$max") ? this : super.stage_max(stage);
  }

  protected override matchStoredRows(
    right: AggregationPipeline,
    localField: string,
    foreignField: string,
    as: string,
  ): Document[] {
    if (!this.external) {
      return super.matchStoredRows(right, localField, foreignField, as);
    }
    assert(
      right instanceof SelectionQuery && right.external,
      "lookup reads another collection of the same external instance",
    );
    return MatchExternalRows(right.external.collection, right.pipeline, {
      localField,
      foreignField,
      as,
    });
  }

  protected async stage_insert(stage: QueryStage<"insert">) {
    assert(this.resultType === "table");
    this.resultType = "insert";
    this._newValue = stage.args[0];
    this._conflictMode = stage.options?.conflict;
  }

  protected async stage_update(stage: QueryStage<"update">) {
    assert(this.resultType === "table" || this.resultType === "selection");
    this.resultType = "update";
    if (this.external) {
      this._newValue = this.external.updateValue(stage);
      return;
    }
    if (UpdatesByFunction(stage)) {
      const queryLookups = this.pendingUnset.length;
      this._updateValue = await DecodeFunction(
        stage.args[0],
        this.context,
        ["$$ROOT"],
        DecodeLiteralValue,
      );
      this.updateLookupFields = this.pendingUnset.slice(queryLookups);
    } else {
      this._updateValue = { $literal: stage.args[0] };
    }
  }

  protected async stage_replace(stage: QueryStage<"replace">) {
    assert(this.resultType === "table" || this.resultType === "selection");
    this.resultType = "replace";
    this._newValue = stage.args[0];
  }

  protected stage_delete() {
    assert(this.resultType === "table" || this.resultType === "selection");
    this.resultType = "delete";
  }
}

/** Decodes a subquery, answering its pipeline only when it reads a table. */
async function ReadTable(
  stages: QueryStage[],
  context: DecodingContext,
): Promise<SelectionQuery | undefined> {
  if (stages[0]?.stage !== "schema") {
    return undefined;
  }
  return SelectionQuery.decode(stages, context);
}
