import assert from "node:assert";
import {
  type AggregateOptions,
  type AggregationCursor,
  type Collection,
  type Document,
  MongoServerError,
} from "mongodb";
import type {
  QueryStage,
  QueryValue,
} from "@antelopejs/interface-database/common";

import {
  type ResolvedIndex,
  ResolveIndex,
  WarnIfNotCrossInstance,
} from "./indexes";
import { GetCollection } from "../../connection";
import { ToChangeEvent } from "./change-event";
import { TakeHeldRows } from "./held-rows";
import { ForgetRefusedHint } from "./index-hints";
import { RequirePreImages } from "./instance-scope";
import type { BsonDocument, BsonValue } from "./external-read";
import { type DecodingContext, PRIMARY_KEY } from "./utils";
import { DecodeFunction, DecodeValue } from "./expression";

/** MongoDB reads no row for the empty `$in`, and every row for the false `$expr` alone. */
const NO_ROWS_FILTER = { [PRIMARY_KEY]: { $in: [] }, $expr: false };

const DOCUMENT_AFTER = "fullDocument";
const DOCUMENT_BEFORE = "fullDocumentBeforeChange";

/** The events with a document after the change. MongoDB looks up the one of an update, and answers `null` once the row is gone. */
const HAS_DOCUMENT_AFTER = {
  $or: [
    { operationType: { $in: ["insert", "replace"] } },
    { [DOCUMENT_AFTER]: { $ne: null } },
  ],
};
const HAS_DOCUMENT_BEFORE = {
  operationType: { $in: ["update", "replace", "delete"] },
};

/**
 * The `$match` of the change events whose document passes a filter after the change or before it, so
 * a feed also delivers the delete of a selected row and the change that takes it out.
 */
function EitherImage(after: Document, before: Document): Document {
  return {
    $match: {
      $or: [
        { $and: [HAS_DOCUMENT_AFTER, after] },
        { $and: [HAS_DOCUMENT_BEFORE, before] },
      ],
    },
  };
}

/** What a pipeline reads: its table and collection, the stages it starts from, and the context it decodes in. */
export interface PipelineSource {
  schemaId: string;
  tableName: string;
  collection: string;
  initialFilter: Document[];
  isChangeStream: boolean;
  /** Whether the change stream's filter reads pre-images, so its collection must record them. */
  needsPreImages?: boolean;
  context: DecodingContext;
}

/**
 * What a query answers: the server's rows, one value of them or a count, or the ids an insert wrote,
 * which are the caller's own values.
 */
export type QueryAnswer = QueryValue | BsonValue | unknown[];

/** What a cursor yields for one row: the row's value, or its change event on a change stream. */
export type CursorValue =
  | QueryValue
  | BsonValue
  | ReturnType<typeof ToChangeEvent>;

interface SortStage {
  $sort: Record<string, number>;
}

/** The most keys MongoDB takes in one `$sort`; past it, chained orders drop their earliest keys. */
const MAX_SORT_KEYS = 32;

/** Kills the server cursor `cursor` still names, if any; one the driver killed or exhausted names none. */
async function KillServerCursor(
  collection: Collection,
  cursor: AggregationCursor<Document>,
): Promise<void> {
  const id = cursor.id;
  if (id === undefined || id.isZero()) {
    return;
  }
  await collection.db
    .command(
      { killCursors: collection.collectionName, cursors: [id] },
      { readPreference: cursor.readPreference },
    )
    .catch(() => undefined);
}

/**
 * The aggregation pipeline of one stream: its state, how it runs, and the stages that filter,
 * project, order or reduce it without rewriting its root.
 */
export class PipelineCore {
  public readonly schemaId: string;
  public readonly tableName: string;
  public readonly collection: string;
  public readonly isChangeStream: boolean;
  private readonly needsPreImages: boolean;
  public readonly context: DecodingContext;
  public resultType = "stream";

  private cursor?: AggregationCursor<Document>;
  protected options: AggregateOptions = {};
  private isClosed = false;

  /**
   * This query will only return one document, ignore the other
   */
  public singleElement = false;

  public reductionDefault?: number;

  /** What a default set on the one row of this query answers when there is no row. */
  protected rowDefault?: QueryValue;

  /**
   * MongoDB does not support values other than objects at the root of aggregation pipelines
   *
   * The `wrappedObject` field contains the actual value we want
   */
  public wrappedObject?: string;

  /**
   * Documents contain fields other than `'_id'` and `wrappedObject` that must not be modified
   */
  public inCompoundObject = false;

  public readonly initialFilter: Document[];
  public readonly pipeline: Document[];

  /**
   * The `$sort` stage of the pipeline whose keys still order its rows. The next `orderBy` replaces it
   * by one `$sort` that ranks on its own keys first, then breaks ties on these.
   */
  protected currentSort?: SortStage;

  public constructor(source: PipelineSource) {
    this.schemaId = source.schemaId;
    this.tableName = source.tableName;
    this.collection = source.collection;
    this.isChangeStream = source.isChangeStream;
    this.needsPreImages = source.needsPreImages ?? false;
    this.context = source.context;
    this.initialFilter = source.initialFilter;
    this.pipeline = [...source.initialFilter];
    if (source.isChangeStream) {
      this.pipeline.unshift(
        {
          $changeStream: {
            fullDocument: "updateLookup",
            fullDocumentBeforeChange: "whenAvailable",
          },
        },
        {
          $addFields: {
            fullDocumentBeforeChange: {
              $ifNull: ["$fullDocumentBeforeChange", "$documentKey"],
            },
          },
        },
      );
    }
  }

  public async run(): Promise<QueryAnswer> {
    const answer = await this.readRows();
    return answer === undefined ? this.emptyAnswer() : answer;
  }

  /** The value a row of the pipeline holds: its wrapped field, `null` when the row lacks it, or the whole row. */
  protected rowValue(row: BsonDocument): BsonValue {
    if (!this.wrappedObject) {
      return row;
    }
    return Object.hasOwn(row, this.wrappedObject)
      ? (row[this.wrappedObject] ?? null)
      : null;
  }

  /** What a query for one value answers when its pipeline yields no row. */
  protected emptyAnswer() {
    return this.reductionDefault ?? this.rowDefault;
  }

  /** The options of the `aggregate` that reads the pipeline's rows. */
  protected async readOptions(
    _collection: Collection,
  ): Promise<AggregateOptions> {
    return this.options;
  }

  private async readWithOptions<Answer>(
    collection: Collection,
    read: (options: AggregateOptions) => Promise<Answer>,
  ): Promise<Answer> {
    const options = await this.readOptions(collection);
    return read(options).catch((error: unknown) => {
      if (
        error instanceof MongoServerError &&
        ForgetRefusedHint(collection, options.hint, error)
      ) {
        return read({ ...options, hint: undefined });
      }
      throw error;
    });
  }

  /** The values of the pipeline's rows, or its one element, undefined when no row holds it. */
  protected async readRows(): Promise<BsonValue> {
    const collection = await GetCollection(this.collection);
    const result = await this.readWithOptions(collection, async (options) => {
      const values: BsonValue[] = [];
      const take = (row: Document) => values.push(this.rowValue(row));
      const cursor = collection.aggregate(this.pipeline, options);
      for await (const row of cursor) {
        take(row);
        await TakeHeldRows(cursor, take);
      }
      return values;
    });
    if (this.singleElement) {
      return result[0];
    }
    return result;
  }

  public async runDebug(limit = 10): Promise<any[]> {
    const collection = await GetCollection(this.collection);
    const results = [];
    try {
      for (let i = 0; i <= this.pipeline.length; ++i) {
        results[i] = await collection
          .aggregate([...this.pipeline.slice(0, i), { $limit: limit }])
          .toArray();
      }
    } catch (e) {
      results.push(e);
    }
    return results;
  }

  /**
   * The cursor's next batch: the row it waits for, then every row the driver already holds, without
   * fetching more. A query for one value that meets no row yields the default that `run` answers. An
   * empty batch means the cursor is exhausted, or was closed before the batch was whole. A read after
   * a close that came later rejects.
   */
  public async readCursor(): Promise<CursorValue[]> {
    const isFirstRead = !this.cursor;
    const row = await this.nextRow();
    if (row === null) {
      const answersDefault =
        isFirstRead && !this.isClosed && this.emptyAnswer() !== undefined;
      return answersDefault ? [this.emptyAnswer()] : [];
    }
    const batch = [this.cursorValue(row)];
    if (this.cursor) {
      await TakeHeldRows(this.cursor, (held) =>
        batch.push(this.cursorValue(held)),
      );
    }
    return this.isClosed ? [] : batch;
  }

  /** The value the cursor yields for one row: its change event on a change stream, else its row value. */
  protected cursorValue(row: Document): CursorValue {
    return this.isChangeStream ? ToChangeEvent(row) : this.rowValue(row);
  }

  /**
   * The cursor's next row, or `null` past the last one or when closed before its first row arrived.
   * The first read of a feed of one instance rejects when its collection records no pre-images.
   */
  protected async nextRow(): Promise<Document | null> {
    if (this.cursor) {
      return this.cursor.next();
    }
    const collection = await GetCollection(this.collection);
    if (this.needsPreImages) {
      await RequirePreImages(collection);
    }
    return this.readWithOptions(collection, async (options) => {
      if (this.isClosed) {
        return null;
      }
      this.cursor = collection.aggregate(this.pipeline, options);
      return this.firstRow(collection, this.cursor);
    });
  }

  /**
   * The cursor's first row. A close that lands while the first `aggregate` is in flight ends the
   * driver's session before the server has named the cursor, so the driver never kills it: once that
   * `aggregate` returns, the cursor it opened is killed here and the read yields `null`.
   */
  private async firstRow(
    collection: Collection,
    cursor: AggregationCursor<Document>,
  ): Promise<Document | null> {
    const row = await cursor.next().finally(async () => {
      if (this.isClosed) {
        await KillServerCursor(collection, cursor);
      }
    });
    return this.isClosed ? null : row;
  }

  public async closeCursor() {
    this.isClosed = true;
    if (this.cursor) {
      await this.cursor.close();
    }
  }

  protected getRoot() {
    return this.wrappedObject ? `$${this.wrappedObject}` : "$$ROOT";
  }

  /** The path of the row's value, or of each row's, once a `$lookup` wrote the rows to `field`. */
  public valueIn(field: string) {
    return `$${field}${this.wrappedObject ? `.${this.wrappedObject}` : ""}`;
  }

  protected getField(field?: string) {
    if (this.wrappedObject) {
      return field ? `${this.wrappedObject}.${field}` : this.wrappedObject;
    }
    return field ?? "$ROOT";
  }

  protected makeWrapped() {
    if (!this.wrappedObject) {
      this.wrappedObject = "_wrapped";
    }
    return this.wrappedObject;
  }

  protected isCrossInstance(): boolean {
    return false;
  }

  protected resolveQueriedIndex(indexId: string | undefined): ResolvedIndex {
    const index = ResolveIndex(this.schemaId, this.tableName, indexId);
    if (this.isCrossInstance()) {
      WarnIfNotCrossInstance(index);
    }
    return index;
  }

  /** Pushes the `$match` of the filter `filterOn` builds, given how to name a field of the row. */
  protected matchRows(filterOn: (path: (field: string) => string) => Document) {
    const under = (image: string) => filterOn((field) => `${image}.${field}`);
    this.pipeline.push(
      this.isChangeStream
        ? EitherImage(under(DOCUMENT_AFTER), under(DOCUMENT_BEFORE))
        : { $match: filterOn((field) => field) },
    );
  }

  /** The filter `match`, with a native one beside its expression when an index of the table can serve it. */
  protected withBounds(match: Document): Document {
    return match;
  }

  protected stage_changes() {
    assert(this.isChangeStream, "Changes call must be last");
    return this;
  }

  protected async stage_filter(stage: QueryStage<"filter">) {
    if (this.isChangeStream) {
      const [after, before] = await Promise.all(
        [DOCUMENT_AFTER, DOCUMENT_BEFORE].map((image) =>
          DecodeFunction(stage.args[0], this.context, [`$${image}`]),
        ),
      );
      this.pipeline.push(EitherImage({ $expr: after }, { $expr: before }));
      return this;
    }
    const filterResult = await DecodeFunction(stage.args[0], this.context, [
      this.getRoot(),
    ]);
    this.pipeline.push({
      $match: this.withBounds({ $expr: filterResult }),
    });
    return this;
  }

  protected stage_pluck(stage: QueryStage<"pluck">) {
    const pluckObject: Record<string, number> = {};
    for (const field of stage.args[0]) {
      pluckObject[this.getField(field)] = 1;
    }
    if (this.isChangeStream) {
      this.pipeline.push({
        $project: {
          _id: 1,
          operationType: 1,
          fullDocument: pluckObject,
          fullDocumentBeforeChange: pluckObject,
        },
      });
    } else if (this.inCompoundObject && this.wrappedObject) {
      const projectedFields: Record<string, string> = {};
      for (const field of stage.args[0]) {
        projectedFields[field] = `$${this.wrappedObject}.${field}`;
      }
      this.pipeline.push({
        $replaceRoot: {
          newRoot: {
            $mergeObjects: [
              "$$ROOT",
              { [this.wrappedObject]: projectedFields },
            ],
          },
        },
      });
    } else {
      this.pipeline.push({
        $project: pluckObject,
      });
    }
    return this;
  }

  protected stage_without(stage: QueryStage<"without">) {
    const withoutObject: Record<string, number> = {};
    for (const field of stage.args[0]) {
      withoutObject[this.getField(field)] = 0;
    }
    if (this.isChangeStream) {
      this.pipeline.push({
        $project: {
          fullDocument: withoutObject,
          fullDocumentBeforeChange: withoutObject,
        },
      });
    } else {
      this.pipeline.push({
        $project: withoutObject,
      });
    }
    return this;
  }

  protected endsSortWithId(index: ResolvedIndex): boolean {
    return !index.fields.includes(PRIMARY_KEY);
  }

  /**
   * Orders the rows on the index, then on the keys of the earlier `orderBy` calls, then on `_id`, so
   * every page of one sort reads the same order. A key after `_id` never counts, as no two rows share it.
   */
  protected stage_orderBy(stage: QueryStage<"orderBy">) {
    assert(!this.isChangeStream, "OrderBy not supported in change streams");
    const index = this.resolveQueriedIndex(stage.options.index);
    const direction = stage.options.direction === "desc" ? -1 : 1;
    const id = this.getField(PRIMARY_KEY);
    const keys = new Map(
      index.fields.map((field) => [this.getField(field), direction]),
    );
    const earlier = this.currentSort;
    if (earlier) {
      this.pipeline.splice(this.pipeline.indexOf(earlier), 1);
      for (const [path, order] of Object.entries(earlier.$sort)) {
        if (keys.size < MAX_SORT_KEYS - 1 && !keys.has(path)) {
          keys.set(path, order);
        }
      }
    }
    if (!keys.has(id) && (earlier || this.endsSortWithId(index))) {
      keys.set(id, earlier?.$sort[id] ?? direction);
    }
    this.currentSort = { $sort: Object.fromEntries(keys) };
    this.pipeline.push(this.currentSort);
    return this;
  }

  protected async stage_slice(stage: QueryStage<"slice">) {
    const offset = await DecodeValue(stage.args[0], this.context);
    if (offset !== 0) {
      this.pipeline.push({ $skip: offset });
    }

    const count = await DecodeValue(stage.args[1], this.context);
    if (count === 0) {
      this.pipeline.push({ $match: NO_ROWS_FILTER });
    } else if (count) {
      this.pipeline.push({ $limit: count });
    }
  }

  protected async stage_nth(stage: QueryStage<"nth">) {
    this.singleElement = true;
    return this.stage_slice({ stage: "slice", args: [stage.args[0], 1] });
  }

  protected rowCount(): Document {
    return { $count: {} };
  }

  protected stage_count(stage: QueryStage<"count">) {
    this.singleElement = true;
    this.reductionDefault = 0;
    if (stage.options.field) {
      const field = this.getField(stage.options.field);
      const wrapped = this.makeWrapped();
      this.pipeline.push(
        {
          $group: {
            _id: null,
            [wrapped]: { $addToSet: `$${field}` },
          },
        },
        {
          $addFields: {
            [wrapped]: { $size: `$${wrapped}` },
          },
        },
      );
    } else {
      const rowCount = this.rowCount();
      this.pipeline.push({
        $group: {
          _id: null,
          [this.makeWrapped()]: rowCount,
        },
      });
    }
  }

  protected stage_sum(stage: QueryStage<"sum">) {
    this.singleElement = true;
    this.reductionDefault = 0;
    assert(stage.options.field || this.wrappedObject);
    const field = this.getField(stage.options.field);
    this.pipeline.push({
      $group: {
        _id: null,
        [this.makeWrapped()]: { $sum: `$${field}` },
      },
    });
    return this;
  }

  protected stage_avg(stage: QueryStage<"avg">) {
    this.singleElement = true;
    assert(stage.options.field || this.wrappedObject);
    const field = this.getField(stage.options.field);
    this.pipeline.push({
      $group: {
        _id: null,
        [this.makeWrapped()]: { $avg: `$${field}` },
      },
    });
    return this;
  }

  protected stage_min(stage: QueryStage<"min">) {
    this.singleElement = true;
    assert(stage.options.field || this.wrappedObject);
    const field = this.getField(stage.options.field);
    this.pipeline.push({
      $group: {
        _id: null,
        [this.makeWrapped()]: { $min: `$${field}` },
      },
    });
    return this;
  }

  protected stage_max(stage: QueryStage<"max">) {
    this.singleElement = true;
    assert(stage.options.field || this.wrappedObject);
    const field = this.getField(stage.options.field);
    this.pipeline.push({
      $group: {
        _id: null,
        [this.makeWrapped()]: { $max: `$${field}` },
      },
    });
    return this;
  }

  protected stage_distinct(stage: QueryStage<"distinct">) {
    const field = this.getField(stage.options.field);
    const wrapped = this.makeWrapped();
    this.pipeline.push({
      $group: {
        _id: null,
        [wrapped]: { $addToSet: `$${field}` },
      },
    });
    if (!this.inCompoundObject) {
      this.pipeline.push({
        $unwind: { path: `$${wrapped}` },
      });
    }
  }
}
