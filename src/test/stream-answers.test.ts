import { expect } from "chai";
import { ValueProxy } from "@antelopejs/interface-database";
import { Schema } from "@antelopejs/interface-database/schema";

interface Order {
  _id: string;
  rank: number;
  kind: string;
  phone?: string | null;
  $price?: number;
}

interface Tables {
  orders: Order;
  limits: { _id: string; most: number };
  empty: { _id: string; kind: string };
}

const INSTANCE = "stream-answers-tenant";

const schema = new Schema<Tables>("stream-answers", {
  orders: { fields: {}, indexes: {} },
  limits: { fields: {}, indexes: {} },
  empty: { fields: {}, indexes: {} },
});

const orders = () => schema.instance(INSTANCE).table("orders");
const limits = () => schema.instance(INSTANCE).table("limits");
const empty = () => schema.instance(INSTANCE).table("empty");

const ORDERS: Order[] = [
  { _id: "a", rank: 1, kind: "x", phone: "1", $price: 5 },
  { _id: "b", rank: 2, kind: "x" },
  { _id: "c", rank: 3, kind: "y", phone: null },
];

function storeOrders() {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await orders().insert(ORDERS).run();
    await limits()
      .insert([
        { _id: "low", most: 1 },
        { _id: "high", most: 2 },
      ])
      .run();
  });

  after(() => schema.destroyInstance(INSTANCE).run());
}

describe("a join whose predicate reads another table", () => {
  storeOrders();

  it("compares with the row the predicate reads", async () => {
    const joined = await orders()
      .joinInner(
        limits(),
        (_order, limit) => limit.key("most").gt(orders().get("a").key("rank")),
        (order, limit) => ({ order: order.key("_id"), limit }),
      )
      .run();
    expect(joined).to.have.deep.members(
      ORDERS.map(({ _id }) => ({
        order: _id,
        limit: { _id: "high", most: 2, _instance: INSTANCE },
      })),
    );
  });

  it("reads that row by a key of the left row, and of the right one", async () => {
    const joined = await orders()
      .joinInner(
        limits(),
        (order, limit) =>
          limit
            .key("most")
            .eq(orders().get(order.key("_id")).key("rank"))
            .and(
              order.key("rank").eq(limits().get(limit.key("_id")).key("most")),
            ),
        (order, limit) => ({
          order: order.key("_id"),
          limit: limit.key("_id"),
        }),
      )
      .run();
    expect(joined).to.have.deep.members([
      { order: "a", limit: "low" },
      { order: "b", limit: "high" },
    ]);
  });
});

describe("a comparison with undefined", () => {
  storeOrders();

  it("tells a field that has a value from one that is null or missing", async () => {
    const rows = await orders()
      .orderBy("rank")
      .map((row) => ({
        has: row.key("phone").ne(undefined),
        lacks: row.key("phone").eq(undefined),
      }))
      .run();
    expect(rows).to.deep.equal([
      { has: true, lacks: false },
      { has: false, lacks: true },
      { has: false, lacks: true },
    ]);
  });
});

describe("a value computed from the default of a missing row", () => {
  storeOrders();

  it("runs do on the fallback of a field", async () => {
    const shout = (id: string) =>
      orders()
        .get(id)
        .key("kind", "none")
        .do((kind) => kind.upcase())
        .run();
    expect(await shout("nobody")).to.equal("NONE");
    expect(await shout("a")).to.equal("X");
  });

  it("runs do on a default document, whole or by field", async () => {
    const guest = { _id: "guest", rank: 7, kind: "g" };
    const missing = () => orders().get("nobody").default(guest);
    const rank = await missing()
      .do((row) => row.key("rank").add(1))
      .run();
    const kind = await missing()
      .key("kind")
      .do((value) => value.upcase())
      .run();
    expect([rank, kind]).to.deep.equal([8, "G"]);
  });

  it("runs do on the count of no row", async () => {
    const next = await empty()
      .count()
      .do((count) => count.add(1))
      .run();
    expect(next).to.equal(1);
  });

  it("runs do on the fallback of a row that a map reads", async () => {
    const kinds = await limits()
      .orderBy("most")
      .map((limit) =>
        orders()
          .get(limit.key("_id"))
          .key("kind", "none")
          .do((kind) => kind.upcase()),
      )
      .run();
    expect(kinds).to.deep.equal(["NONE", "NONE"]);
  });
});

describe("the list that distinct answers without a field", () => {
  storeOrders();

  it("reaches the stages behind it whole", async () => {
    const kinds = () => orders().key("kind").distinct();
    expect(await kinds().run()).to.have.members(["x", "y"]);
    const count = await kinds()
      .do((list) => list.count())
      .run();
    expect(count).to.equal(2);
  });

  it("is empty over no row", async () => {
    const kinds = () => empty().key("kind").distinct();
    expect(await kinds().run()).to.deep.equal([]);
    const count = await kinds()
      .do((list) => list.count())
      .run();
    expect(count).to.equal(0);
  });
});

describe("a constant list", () => {
  storeOrders();

  it("counts its values and tells whether it has any", async () => {
    const row = await orders()
      .get("a")
      .do(() => ({
        count: ValueProxy.constant([1, 2]).count(),
        one: ValueProxy.constant([7]).count(),
        isEmpty: ValueProxy.constant([1, 2]).isempty(),
        isNothingEmpty: ValueProxy.constant<number[]>([]).isempty(),
      }))
      .run();
    expect(row).to.deep.equal({
      count: 2,
      one: 1,
      isEmpty: false,
      isNothingEmpty: true,
    });
  });
});

describe("a fallback that is a value proxy", () => {
  storeOrders();

  it("stands for its value in key", async () => {
    const phones = await orders()
      .orderBy("rank")
      .key("phone", ValueProxy.constant("none"))
      .run();
    expect(phones).to.deep.equal(["1", "none", "none"]);
    const missing = await orders()
      .get("nobody")
      .key("phone", ValueProxy.constant("none"))
      .run();
    expect(missing).to.equal("none");
  });
});

describe("a field whose name starts with $", () => {
  storeOrders();

  it("is read by key", async () => {
    const prices = await orders().orderBy("rank").key("$price", 0).run();
    expect(prices).to.deep.equal([5, 0, 0]);
  });

  it("is written by an insert that replaces a row, and by replace", async () => {
    const stored = () => orders().get("priced").run();
    const row = { _id: "priced", rank: 9, kind: "z", $price: 2 };
    await orders().insert(row, { conflict: "replace" }).run();
    await orders()
      .insert({ ...row, $price: 3 }, { conflict: "replace" })
      .run();
    const inserted = await stored();
    await orders()
      .get("priced")
      .replace({ ...row, $price: 4 })
      .run();
    const replaced = await stored();
    await orders().get("priced").delete().run();
    expect(inserted).to.deep.include({ ...row, $price: 3 });
    expect(replaced).to.deep.include({ ...row, $price: 4 });
  });
});
