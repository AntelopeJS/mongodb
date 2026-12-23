import assert from "node:assert/strict";
import type { Document } from "mongodb";
import type { Query } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

import * as connection from "../connection";
import { SelectionQuery } from "../implementations/database/selection";
import { collectionName, isDocument } from "../implementations/database/utils";

interface Category {
  _id: string;
  label: string;
}

interface Product {
  _id: string;
  name: string;
}

interface Tables {
  cats: Category;
  prods: Product;
}

const SCHEMA_ID = "map-lookup-keys";
const INSTANCE = "t";

let schema: Schema<Tables>;

describe("a key lookup inside a map", () => {
  before(async () => {
    schema = new Schema<Tables>(SCHEMA_ID, {
      cats: { fields: {}, indexes: {} },
      prods: { fields: {}, indexes: {} },
    });
    await schema.createInstance(INSTANCE).run();
    const instance = schema.instance(INSTANCE);
    await instance
      .table("cats")
      .insert([
        { _id: "constructor", label: "C" },
        { _id: "other", label: "O" },
      ])
      .run();
    await instance.table("prods").insert({ _id: "p", name: "P" }).run();
  });

  it("reads an id named after an Object.prototype member like any other id", async () => {
    const cases: [string, string | undefined][] = [
      ["other", "O"],
      ["constructor", "C"],
      ["toString", undefined],
    ];
    for (const [key, label] of cases) {
      const instance = schema.instance(INSTANCE);
      const rows = await instance
        .table("prods")
        .map((row) => row.merge({ cat: instance.table("cats").get(key) }))
        .run();
      assert.equal(rows.length, 1, `key ${key}`);
      const [row] = rows;
      assert.equal(row.cat?.label, label, `key ${key}`);
    }
  });
});

interface Tag {
  _id: string;
  group: string;
  parts?: { code: string }[];
}

interface Article {
  _id: string;
  tags: string[];
}

interface ArticleTables {
  articles: Article;
  tags: Tag;
}

const ARTICLES_SCHEMA_ID = "map-lookup-arrays";
const OTHER_INSTANCE = "other";
const EMPTY_INSTANCE = "empty";
const ARTICLES = collectionName(ARTICLES_SCHEMA_ID, "articles");
const TAG_COUNT = 60;
const GROUP_COUNT = 30;
const IN_REQUIRES_AN_ARRAY = 40081;
const NOT_ARRAYS: [string, Document][] = [
  ["missing", {}],
  ["null", { tags: null }],
  ["string", { tags: "tag-1" }],
  ["number", { tags: 1 }],
];

describe("a key lookup inside a map over an array", () => {
  let articles: Schema<ArticleTables>;

  const storeArticle = async (article: Document) => {
    const collection = await connection.GetCollection(ARTICLES);
    await collection.deleteMany({});
    await collection.insertOne({ _instance: INSTANCE, ...article });
  };

  const tagsById = (instance = INSTANCE) =>
    articles
      .instance(INSTANCE)
      .table("articles")
      .map((row) =>
        row
          .key("tags")
          .map((id) => articles.instance(instance).table("tags").get(id)),
      );

  const tagsBy = (index: string) =>
    articles
      .instance(INSTANCE)
      .table("articles")
      .map((row) =>
        row
          .key("tags")
          .map((key) =>
            articles.instance(INSTANCE).table("tags").getAll(key, index),
          ),
      );

  const lookupStats = async (query: Query<unknown>) => {
    const { pipeline } = await SelectionQuery.decode(query.build());
    const collection = await connection.GetCollection(ARTICLES);
    const explain: Document = await collection
      .aggregate(pipeline)
      .explain("executionStats");
    const stages: unknown = explain.stages;
    const lookup = [stages]
      .flat()
      .filter(isDocument)
      .filter((stage) => "$lookup" in stage)
      .at(-1);
    return {
      indexes: String(lookup?.indexesUsed).split(","),
      examined: Number(lookup?.totalDocsExamined),
    };
  };

  const ids = (tags: (Tag | null)[]) => tags.map((tag) => tag?._id ?? null);

  before(async () => {
    articles = new Schema<ArticleTables>(ARTICLES_SCHEMA_ID, {
      articles: { fields: {}, indexes: {} },
      tags: {
        fields: {},
        indexes: { group: {}, code: { fields: ["parts.code"] } },
      },
    });
    for (const id of [INSTANCE, OTHER_INSTANCE, EMPTY_INSTANCE]) {
      await articles.createInstance(id).run();
    }
    await articles
      .instance(INSTANCE)
      .table("tags")
      .insert(
        Array.from({ length: TAG_COUNT }, (_, position) => ({
          _id: `tag-${position}`,
          group: `group-${position % GROUP_COUNT}`,
          ...(position === 0 && { parts: [{ code: "a" }, { code: "b" }] }),
        })),
      )
      .run();
    await articles
      .instance(OTHER_INSTANCE)
      .table("tags")
      .insert({ _id: "foreign", group: "group-1" })
      .run();
  });

  it("reads the rows through the index of the key instead of the whole instance", async () => {
    await storeArticle({ tags: ["tag-1", "tag-2"] });
    const byId = await lookupStats(tagsById());
    assert.ok(byId.indexes.includes("_id_"), byId.indexes.join());
    assert.ok(byId.examined < TAG_COUNT, `examined ${byId.examined}`);

    await storeArticle({ tags: ["group-1", "group-2"] });
    const byGroup = await lookupStats(tagsBy("group"));
    assert.ok(byGroup.indexes.includes("group__i__id"), byGroup.indexes.join());
    assert.ok(byGroup.examined < TAG_COUNT, `examined ${byGroup.examined}`);
  });

  it("answers each element in order, with null for an id its instance does not hold", async () => {
    await storeArticle({
      tags: ["tag-2", "foreign", "tag-1", "unknown", "tag-2"],
    });
    const [tags] = await tagsById().run();
    assert.deepEqual(ids(tags), ["tag-2", null, "tag-1", null, "tag-2"]);
  });

  it("answers every row of each key, and none for an unknown one", async () => {
    await storeArticle({ tags: ["group-1", "unknown", "group-1"] });
    const [tags] = await tagsBy("group").run();
    const group = ["tag-1", `tag-${GROUP_COUNT + 1}`];
    assert.deepEqual(tags.map(ids), [group, [], group]);
  });

  it("answers an empty array for an empty array", async () => {
    await storeArticle({ tags: [] });
    assert.deepEqual(await tagsById().run(), [[]]);
  });

  it("compares the whole array a dotted index field reads", async () => {
    await storeArticle({ tags: [["a", "b"], ["a"]] });
    const [tags] = await tagsBy("code").run();
    assert.deepEqual(tags.map(ids), [["tag-0"], []]);
  });

  for (const [name, article] of NOT_ARRAYS) {
    it(`refuses a ${name} source`, async () => {
      await storeArticle(article);
      await assert.rejects(tagsById().run(), { code: IN_REQUIRES_AN_ARRAY });
    });
  }

  it("answers null for a missing or null source when the other table is empty", async () => {
    for (const article of [{}, { tags: null }]) {
      await storeArticle(article);
      assert.deepEqual(await tagsById(EMPTY_INSTANCE).run(), [null]);
    }
  });
});
