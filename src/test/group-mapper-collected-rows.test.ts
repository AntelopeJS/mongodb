import assert from "node:assert/strict";
import { Schema } from "@antelopejs/interface-database/schema";

const INSTANCE = "collected-rows-tenant";
const CROWD = "collected-rows-crowd";
const CROWD_SHOPS = 120;

interface Sale {
  _id: string;
  shop: string;
  rank: number;
  total: number;
  note?: string;
  meta: { sku: string };
}

interface Shop {
  _id: string;
  label: string;
}

const schema = new Schema<{ sales: Sale; shops: Shop }>("collected-rows", {
  sales: {
    fields: {},
    indexes: { shop: {}, skuShop: { fields: ["meta.sku", "shop"] } },
  },
  shops: { fields: {}, indexes: {} },
});

const sales = () => schema.instance(INSTANCE).table("sales");
const shops = () => schema.instance(INSTANCE).table("shops");

const SIZES = [4, 2, 1, 1, 3];
const SHOPS = SIZES.map((_, at) => `shop-${at}`);

function RanksOf(shop: number): number[] {
  return Array.from({ length: SIZES[shop] }, (_, at) => shop * 10 + at);
}

async function Seed() {
  await schema.createInstance(INSTANCE).run();
  await sales()
    .insert(
      SHOPS.flatMap((shop, at) =>
        RanksOf(at).map((rank, place) => ({
          _id: `sale-${rank}`,
          shop,
          rank,
          total: place,
          meta: { sku: place % 2 === 0 ? "even" : "odd" },
          ...(place === 0 && { note: `first of ${shop}` }),
        })),
      ),
    )
    .run();
  await schema.createInstance(CROWD).run();
  await schema
    .instance(CROWD)
    .table("sales")
    .insert(
      Array.from({ length: CROWD_SHOPS }, (_, at) =>
        Array.from({ length: 1 + (at % 4) }, (_, place) => ({
          _id: `sale-${at}-${place}`,
          shop: `shop-${at}`,
          rank: at * 10 + place,
          total: place,
          meta: { sku: "even" },
        })),
      ).flat(),
    )
    .run();
  await shops()
    .insert(SHOPS.map((_id) => ({ _id, label: _id.toUpperCase() })))
    .run();
}

describe("the rows a group mapper slices", () => {
  before(Seed);

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
    await schema.destroyInstance(CROWD).run();
  });

  it("answers no row twice when a group holds fewer rows than the slice takes", async () => {
    const answers = await schema
      .instance(CROWD)
      .table("sales")
      .group("shop", (rows) => ({
        places: rows.slice(0, 3).map((row) => row.key("total")),
        later: rows
          .slice(1, 9)
          .slice(0, 2)
          .map((row) => row.key("total")),
        count: rows.count(),
      }))
      .run();
    assert.equal(answers.length, CROWD_SHOPS);
    for (const { places, later, count } of answers) {
      assert.deepEqual(places, [0, 1, 2].slice(0, count));
      assert.deepEqual(later, [1, 2].slice(0, count - 1));
    }
  });

  it("reads a field of the picked row, not of the next row that has one", async () => {
    const answers = await sales()
      .group("shop", (rows, shop) => ({
        shop,
        note: rows.orderBy("rank", "desc").nth(0).key("note"),
        notes: rows
          .orderBy("rank", "desc")
          .slice(0, 2)
          .map((row) => row.key("note")),
      }))
      .orderBy("shop")
      .slice(0, 3)
      .run();
    assert.deepEqual(answers, [
      { shop: "shop-0", note: null, notes: [null, null] },
      { shop: "shop-1", note: null, notes: [null, "first of shop-1"] },
      { shop: "shop-2", note: "first of shop-2", notes: ["first of shop-2"] },
    ]);
  });

  it("maps only the rows the slice keeps", async () => {
    const answers = await sales()
      .filter((row) => row.key("shop").eq("shop-0"))
      .group("shop", (rows) =>
        rows
          .orderBy("total", "desc")
          .slice(0, 3)
          .map((row) => row.key("rank").div(row.key("total"))),
      )
      .run();
    assert.deepEqual(answers, [[1, 1, 1]]);
  });

  it("orders and slices again the values a map behind a slice made", async () => {
    const answers = await sales()
      .group("shop", (rows, shop) => ({
        shop,
        lowest: rows
          .orderBy("rank")
          .slice(0, 3)
          .map((row) => ({ least: row.key("rank").mul(-1) }))
          .orderBy("least")
          .slice(0, 1)
          .map((row) => row.key("least")),
      }))
      .orderBy("shop")
      .run();
    assert.deepEqual(
      answers.map(({ lowest }) => lowest),
      SHOPS.map((_, at) => [-Math.max(...RanksOf(at).slice(0, 3))]),
    );
  });
});

describe("the stages beside and behind the slice of a group mapper", () => {
  before(Seed);

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
    await schema.destroyInstance(CROWD).run();
  });

  it("reads the group key, a reduction of the group and another table in a map behind a slice", async () => {
    const answers = await sales()
      .group("shop", (rows, shop) =>
        rows
          .orderBy("rank")
          .slice(0, 1)
          .map((row) => ({
            shop,
            aboveMost: row.key("total").sub(rows.max("total")),
            label: shops().get(row.key("shop")).key("label"),
          })),
      )
      .run();
    assert.deepEqual(
      answers.flat().sort((a, b) => a.shop.localeCompare(b.shop)),
      SHOPS.map((shop, at) => ({
        shop,
        aboveMost: 1 - SIZES[at],
        label: shop.toUpperCase(),
      })),
    );
  });

  it("keeps the rest of the row in a `without` behind a slice", async () => {
    const [row] = await sales()
      .filter((sale) => sale.key("shop").eq("shop-1"))
      .group("shop", (rows) => rows.orderBy("rank").slice(1, 1).without("_id"))
      .run();
    assert.deepEqual(row, [
      {
        shop: "shop-1",
        rank: 11,
        total: 1,
        meta: { sku: "odd" },
        _instance: INSTANCE,
      },
    ]);
  });

  it("answers no row for an empty slice that starts past the first row", async () => {
    const answers = await sales()
      .group("shop", (rows) => rows.slice(1, 0).map((row) => row.key("rank")))
      .run();
    assert.deepEqual(
      answers,
      SHOPS.map(() => []),
    );
  });

  it("answers a query on another table beside the reductions of the group", async () => {
    const answers = await sales()
      .group("shop", (rows, shop) => ({
        label: shops().get(shop).key("label"),
        first: shops().get("shop-0").key("label"),
        count: rows.count(),
      }))
      .orderBy("label")
      .run();
    assert.deepEqual(
      answers,
      SHOPS.map((shop, at) => ({
        label: shop.toUpperCase(),
        first: "SHOP-0",
        count: SIZES[at],
      })),
    );
  });

  it("nests a dotted field of a compound index in the group key, as its rows do", async () => {
    const answers = await sales()
      .filter((row) => row.key("shop").eq("shop-0"))
      .group("skuShop", (rows, key) => ({ key, count: rows.count() }))
      .run();
    assert.deepEqual(
      answers.sort((a, b) =>
        JSON.stringify(a.key).localeCompare(JSON.stringify(b.key)),
      ),
      [
        { key: { meta: { sku: "even" }, shop: "shop-0" }, count: 2 },
        { key: { meta: { sku: "odd" }, shop: "shop-0" }, count: 2 },
      ],
    );
  });
});
