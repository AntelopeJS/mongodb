import { expect } from "chai";
import { Schema } from "@antelopejs/interface-database/schema";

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
