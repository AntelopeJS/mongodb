import { expect } from "chai";
import { Schema } from "@antelopejs/interface-database/schema";
import type { Document } from "mongodb";

import { GetCollection, GetDatabase } from "../connection";
import { collectionName } from "../implementations/database/utils";

interface Post {
  _id: string;
  author?: string | null;
  tags?: string[];
}

interface User {
  _id: string;
  handle?: string;
  rank: number;
}

const INSTANCE = "lookup-rows-tenant";

const schema = new Schema<{ posts: Post; users: User }>("lookup-rows", {
  posts: { fields: {}, indexes: {} },
  users: { fields: {}, indexes: { rank: {} } },
});

const posts = () => schema.instance(INSTANCE).table("posts");
const users = () => schema.instance(INSTANCE).table("users");

const ANN = { _id: "u1", handle: "ann", rank: 1, _instance: INSTANCE };
const BOB = { _id: "u2", handle: "bob", rank: 2, _instance: INSTANCE };

describe("a lookup over the rows its other stream answers", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await posts()
      .insert([
        { _id: "p1", author: "ann", tags: ["ann", "bob"] },
        { _id: "p2", author: null, tags: [] },
        { _id: "p3" },
      ])
      .run();
    await users()
      .insert([
        { _id: "u1", handle: "ann", rank: 1 },
        { _id: "u2", handle: "bob", rank: 2 },
        { _id: "u3", rank: 3 },
      ])
      .run();
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  it("finds no row for a key that is null, missing or an empty list", async () => {
    const authors = await posts()
      .orderBy("_id")
      .lookup(users(), "author", "handle")
      .run();
    const tags = await posts()
      .orderBy("_id")
      .slice(0, 2)
      .lookup(users().orderBy("_id"), "tags", "handle")
      .run();

    expect(authors.map((post) => post.author ?? null)).to.deep.equal([
      ANN,
      null,
      null,
    ]);
    expect(tags.map((post) => post.tags)).to.deep.equal([[ANN, BOB], []]);
  });

  it("answers the mapped rows of the other stream, matched on a mapped field", async () => {
    const mapped = users().map((user) => ({
      name: user.key("handle"),
      place: user.key("rank"),
    }));

    const [post] = await posts()
      .orderBy("_id")
      .slice(0, 1)
      .lookup(mapped, "author", "name")
      .run();
    const [tagged] = await posts()
      .orderBy("_id")
      .slice(0, 1)
      .lookup(mapped.orderBy("place"), "tags", "name")
      .run();

    expect(post.author).to.deep.equal({ name: "ann", place: 1 });
    expect(tagged.tags).to.deep.equal([
      { name: "ann", place: 1 },
      { name: "bob", place: 2 },
    ]);
  });

  it("slices the other stream once, not once per row", async () => {
    const lastUser = users()
      .filter((user) => user.key("rank").lt(3))
      .orderBy("rank", "desc")
      .slice(0, 1);

    const [post] = await posts()
      .orderBy("_id")
      .slice(0, 1)
      .lookup(lastUser, "author", "handle")
      .run();
    const [tagged] = await posts()
      .orderBy("_id")
      .slice(0, 1)
      .lookup(lastUser, "tags", "handle")
      .run();

    expect(post.author ?? null).to.equal(null);
    expect(tagged.tags).to.deep.equal([BOB]);
  });
});

const OTHER_INSTANCE = "lookup-rows-guest";
const MEMBERS = 50;
const byId = new Schema<{ posts: Post; users: User }>("lookup-by-id", {
  posts: { fields: {}, indexes: {} },
  users: { fields: {}, indexes: { rank: {}, handle: {} } },
});
const members = () => byId.instance(INSTANCE).table("posts").orderBy("_id");
const people = (instance = INSTANCE) => byId.instance(instance).table("users");
const handles = () => people().pluck("_id", "handle");
const person = (position: number) => ({
  _id: `u${position}`,
  rank: position,
  handle: `h${position}`,
});
const byKey = (left: { _id: string }, right: { _id: string }) =>
  left._id < right._id ? -1 : left._id > right._id ? 1 : 0;

async function planCacheLookups(): Promise<number> {
  const database = await GetDatabase();
  const status = await database.admin().serverStatus();
  const hits: unknown = status.metrics.query.planCache.classic.hits;
  const misses: unknown = status.metrics.query.planCache.classic.misses;
  return Number(hits) + Number(misses);
}

describe("a lookup on the _id of the other stream", () => {
  before(async () => {
    await byId.createInstance(INSTANCE).run();
    await byId.createInstance(OTHER_INSTANCE).run();
    await people()
      .insert(Array.from({ length: MEMBERS }, (_, at) => person(at)))
      .run();
    await people(OTHER_INSTANCE)
      .insert({ _id: "guest", handle: "guest", rank: 0 })
      .run();
    const stored = await GetCollection(collectionName("lookup-by-id", "users"));
    const keyless: Document = { _id: null, _instance: INSTANCE };
    await stored.insertOne(keyless);
  });

  after(async () => {
    await byId.destroyInstance(INSTANCE).run();
    await byId.destroyInstance(OTHER_INSTANCE).run();
  });

  afterEach(async () => {
    await byId.instance(INSTANCE).table("posts").delete().run();
  });

  it("reads the joined rows without planning a query for each of them", async () => {
    await byId
      .instance(INSTANCE)
      .table("posts")
      .insert(
        Array.from({ length: MEMBERS }, (_, at) => ({
          _id: `p${at}`,
          author: `u${at}`,
        })),
      )
      .run();

    const start = await planCacheLookups();
    const whole = await members().lookup(people(), "author", "_id").run();
    const afterWhole = await planCacheLookups();
    const plucked = await members().lookup(handles(), "author", "_id").run();
    const afterPlucked = await planCacheLookups();

    expect(whole).to.deep.equal(
      Array.from({ length: MEMBERS }, (_, at) => ({
        _id: `p${at}`,
        author: { ...person(at), _instance: INSTANCE },
        _instance: INSTANCE,
      })).sort(byKey),
    );
    expect(plucked).to.deep.equal(
      Array.from({ length: MEMBERS }, (_, at) => ({
        _id: `p${at}`,
        author: { _id: `u${at}`, handle: `h${at}` },
        _instance: INSTANCE,
      })).sort(byKey),
    );
    expect(afterWhole - start).to.be.below(MEMBERS / 2);
    expect(afterPlucked - afterWhole).to.be.below(MEMBERS / 2);
  });

  it("joins no row of another instance, nor any for a key that is null, missing or unknown", async () => {
    await byId
      .instance(INSTANCE)
      .table("posts")
      .insert([
        { _id: "p1", author: "u1" },
        { _id: "p2", author: "guest" },
        { _id: "p3", author: null },
        { _id: "p4" },
        { _id: "p5", author: "nobody" },
      ])
      .run();

    const whole = await members().lookup(people(), "author", "_id").run();
    const plucked = await members().lookup(handles(), "author", "_id").run();

    const none = [null, null, null, null];
    expect(whole.map((post) => post.author ?? null)).to.deep.equal([
      { ...person(1), _instance: INSTANCE },
      ...none,
    ]);
    expect(plucked.map((post) => post.author ?? null)).to.deep.equal([
      { _id: "u1", handle: "h1" },
      ...none,
    ]);
  });

  it("answers the rows of a list of keys once each, in the order of their _id", async () => {
    await byId
      .instance(INSTANCE)
      .table("posts")
      .insert([
        { _id: "p1", tags: ["u3", "guest", "u1", "u3", "nobody"] },
        { _id: "p2", tags: [] },
      ])
      .run();

    const rows = await members().lookup(handles(), "tags", "_id").run();

    expect(rows.map((post) => post.tags)).to.deep.equal([
      [
        { _id: "u1", handle: "h1" },
        { _id: "u3", handle: "h3" },
      ],
      [],
    ]);
  });

  it("keeps the fields it plucks in the order they are stored", async () => {
    await byId
      .instance(INSTANCE)
      .table("posts")
      .insert({ _id: "p1", author: "u1" })
      .run();

    const [post] = await members()
      .lookup(people().pluck("_id", "handle", "rank"), "author", "_id")
      .run();

    expect(Object.keys(post.author ?? {})).to.deep.equal([
      "_id",
      "rank",
      "handle",
    ]);
  });
});
