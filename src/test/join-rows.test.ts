import assert from "node:assert/strict";
import { expect } from "chai";
import { Query } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

import { RunQuery } from "../implementations/database/query";

interface Author {
  _id: string;
}

interface Book {
  _id: string;
  author?: string;
  rank: number;
}

const INSTANCE = "join-rows-tenant";

const schema = new Schema<{ authors: Author; books: Book }>("join-rows", {
  authors: { fields: {}, indexes: {} },
  books: { fields: {}, indexes: { rank: {} } },
});

const authors = () => schema.instance(INSTANCE).table("authors").orderBy("_id");
const books = () => schema.instance(INSTANCE).table("books");

describe("a join over the rows its right stream answers", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await schema
      .instance(INSTANCE)
      .table("authors")
      .insert([{ _id: "ann" }, { _id: "bob" }, { _id: "cid" }])
      .run();
    await books()
      .insert([
        { _id: "b1", author: "ann", rank: 1 },
        { _id: "b2", author: "ann", rank: 2 },
        { _id: "b3", author: "bob", rank: 3 },
      ])
      .run();
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  it("reads the mapped value of the right stream in the predicate and the mapper", async () => {
    const rows = await authors()
      .joinInner(
        books().map((book) => ({
          writer: book.key("author"),
          place: book.key("rank"),
        })),
        (author, book) => author.key("_id").eq(book.key("writer")),
        (author, book) => ({
          author: author.key("_id"),
          place: book.key("place"),
        }),
      )
      .orderBy("place")
      .run();

    expect(rows).to.deep.equal([
      { author: "ann", place: 1 },
      { author: "ann", place: 2 },
      { author: "bob", place: 3 },
    ]);
  });

  it("slices the right stream once, not once per left row", async () => {
    const rows = await authors()
      .joinInner(
        books().orderBy("rank", "desc").slice(0, 1),
        (author, book) => author.key("_id").eq(book.key("author")),
        (author, book) => ({
          author: author.key("_id"),
          book: book.key("_id"),
        }),
      )
      .run();

    expect(rows).to.deep.equal([{ author: "bob", book: "b3" }]);
  });

  it("hands the mapper of a left join null for a row without a match", async () => {
    const rows = await authors()
      .join(
        books().filter((book) => book.key("rank").gt(2)),
        (author, book) => author.key("_id").eq(book.key("author")),
        (author, book) => ({ author: author.key("_id"), book }),
      )
      .orderBy("author")
      .run();

    expect(rows).to.deep.equal([
      { author: "ann", book: null },
      {
        author: "bob",
        book: { _id: "b3", author: "bob", rank: 3, _instance: INSTANCE },
      },
      { author: "cid", book: null },
    ]);
  });

  it("refuses union, join and lookup whose right stream reads no table", async () => {
    const noTable = new Query<unknown[]>({ stage: "constant", args: [[]] });
    const left = authors().build();
    await assert.rejects(
      RunQuery([...left, { stage: "union", args: [noTable] }]),
      { message: "Union must read a table" },
    );
    await assert.rejects(
      RunQuery([
        ...left,
        {
          stage: "join",
          options: { innerOnly: false },
          args: [
            noTable,
            { stage: "func", args: [[], true] },
            { stage: "func", args: [[], null] },
          ],
        },
      ]),
      { message: "Join must read a table" },
    );
    await assert.rejects(
      RunQuery([
        ...left,
        {
          stage: "lookup",
          options: { localKey: "_id", otherKey: "_id" },
          args: [noTable],
        },
      ]),
      { message: "Lookup must read a table" },
    );
  });
});
