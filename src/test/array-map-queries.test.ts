import assert from "node:assert/strict";
import { Schema } from "@antelopejs/interface-database/schema";

interface Tag {
  _id: string;
  group: string;
  next: string;
}

interface Article {
  _id: string;
  tags: string[];
  groups: string[];
  wanted: string;
}

const INSTANCE = "full";
const EMPTY_INSTANCE = "empty";

const schema = new Schema<{ articles: Article; tags: Tag }>(
  "array-map-queries",
  {
    articles: { fields: {}, indexes: {} },
    tags: { fields: {}, indexes: { group: {} } },
  },
);

const articles = () => schema.instance(INSTANCE).table("articles");
const tagsOf = (instance: string) => schema.instance(instance).table("tags");

describe("a query on each key of a map over an array", () => {
  before(async () => {
    for (const id of [INSTANCE, EMPTY_INSTANCE]) {
      await schema.createInstance(id).run();
    }
    await tagsOf(INSTANCE)
      .insert([
        { _id: "a", group: "x", next: "b" },
        { _id: "b", group: "y", next: "c" },
        { _id: "c", group: "x", next: "none" },
      ])
      .run();
    await articles()
      .insert({
        _id: "one",
        tags: ["b", "unknown", "a", "b"],
        groups: ["x", "y"],
        wanted: "x",
      })
      .run();
  });

  after(async () => {
    for (const id of [INSTANCE, EMPTY_INSTANCE]) {
      await schema.destroyInstance(id).run();
    }
  });

  const byId = (instance: string) =>
    articles()
      .map((row) => {
        const ids = row.key("tags");
        const tags = tagsOf(instance);
        return {
          key: ids.map((id) => tags.get(id).key("group")),
          fallback: ids.map((id) => tags.get(id).key("group", "none")),
          pluck: ids.map((id) => tags.get(id).pluck("group")),
          mapped: ids.map((id) =>
            tags.get(id).do((tag) => ({ from: tag.key("group") })),
          ),
          count: ids.map((id) => tags.getAll(id).count()),
        };
      })
      .run();

  it("answers what the stages after a get make of each row", async () => {
    assert.deepEqual(await byId(INSTANCE), [
      {
        key: ["y", null, "x", "y"],
        fallback: ["y", "none", "x", "y"],
        pluck: [
          { _id: "b", group: "y" },
          null,
          { _id: "a", group: "x" },
          { _id: "b", group: "y" },
        ],
        mapped: [{ from: "y" }, null, { from: "x" }, { from: "y" }],
        count: [1, 0, 1, 1],
      },
    ]);
  });

  it("answers the default of each key when the other table is empty", async () => {
    const none = [null, null, null, null];
    assert.deepEqual(await byId(EMPTY_INSTANCE), [
      {
        key: none,
        fallback: ["none", "none", "none", "none"],
        pluck: none,
        mapped: none,
        count: [0, 0, 0, 0],
      },
    ]);
  });

  it("filters, orders and slices the rows of each key, and reads the outer row", async () => {
    const tags = tagsOf(INSTANCE);
    assert.deepEqual(
      await articles()
        .map((row) => ({
          last: row.key("groups").map((group) =>
            tags
              .getAll(group, "group")
              .orderBy("_id", "desc")
              .slice(0, 1)
              .map((tag) => tag.key("_id")),
          ),
          wanted: row.key("tags").map((id) =>
            tags
              .getAll(id)
              .filter((tag) => tag.key("group").eq(row.key("wanted")))
              .count(),
          ),
        }))
        .run(),
      [{ last: [["c"], ["b"]], wanted: [0, 0, 1, 0] }],
    );
  });

  it("reads another row by the same key inside the query of each key", async () => {
    const tags = tagsOf(INSTANCE);
    assert.deepEqual(
      await articles()
        .map((row) =>
          row.key("tags").map((id) =>
            tags.get(id).do((tag) => ({
              next: tags.get(tag.key("next")).key("group"),
              same: tags.get(id).key("_id"),
            })),
          ),
        )
        .run(),
      [
        [
          { next: "x", same: "b" },
          null,
          { next: "y", same: "a" },
          { next: "x", same: "b" },
        ],
      ],
    );
  });
});
