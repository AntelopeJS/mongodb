import assert from "node:assert/strict";
import { ValueProxy } from "@antelopejs/interface-database";

/**
 * @typedef {object} PricedRow
 * @property {string} _id
 * @property {string} kind
 * @property {number} n
 * @property {Record<string, number>} cost
 * @property {string} [gone]
 */

export const PRICED_TABLE = {
  fields: { _id: "string", kind: "string", n: "number", cost: "object" },
  indexes: {
    cost: { fields: ["cost"] },
    pair: { fields: ["kind", "cost"] },
  },
};

/** @type {PricedRow[]} */
export const PRICED_ROWS = [
  { _id: "a", kind: "x", n: 1, cost: { $price: 1 } },
  { _id: "b", kind: "x", n: 2, cost: { $price: 5 } },
  { _id: "c", kind: "y", n: 3, cost: { $price: 9 } },
];

/** @param {import("@antelopejs/interface-database").Query<PricedRow[]>} query */
async function Ids(query) {
  const rows = await query.run();
  return rows.map((row) => row._id).sort();
}

/**
 * The cases a table that holds `PRICED_ROWS` passes, whoever created its collection.
 *
 * @param {() => import("@antelopejs/interface-database").Table<PricedRow>} Rows
 */
export function FieldNameCases(Rows) {
  const First = () => Rows().filter((row) => row.key("n").eq(1));

  it("merge writes the record", async () => {
    assert.deepEqual(
      await First()
        .map((row) => row.key("cost").merge({ total: { $price: 2 } }))
        .run(),
      [{ $price: 1, total: { $price: 2 } }],
    );
  });

  it("map answers a record of constants and fields, without a field the row lacks", async () => {
    assert.deepEqual(
      await First()
        .map((row) => ({
          kind: row.key("kind"),
          $price: row.key("n"),
          "net.price": { "": row.key("n"), $tax: [{ $rate: 2 }] },
          gone: row.key("gone"),
          $gone: row.key("gone"),
        }))
        .run(),
      [{ kind: "x", $price: 1, "net.price": { "": 1, $tax: [{ $rate: 2 }] } }],
    );
  });

  it("a default, a constant list and includes read the record", async () => {
    assert.deepEqual(
      await First()
        .map((row) => ({
          fallback: row.key("gone", { $price: 0 }),
          list: ValueProxy.constant([{ $price: 1 }]),
          held: ValueProxy.constant([{ $price: 1 }]).includes(row.key("cost")),
          other: ValueProxy.constant([1]).includes({ $price: 1 }),
        }))
        .run(),
      [
        {
          fallback: { $price: 0 },
          list: [{ $price: 1 }],
          held: true,
          other: false,
        },
      ],
    );
  });

  it("a filter compares with the record", async () => {
    const five = { $price: 5 };

    assert.deepEqual(
      {
        eq: await Ids(Rows().filter((row) => row.key("cost").eq(five))),
        ne: await Ids(Rows().filter((row) => row.key("cost").ne(five))),
        gt: await Ids(Rows().filter((row) => row.key("cost").gt(five))),
        ge: await Ids(Rows().filter((row) => row.key("cost").ge(five))),
        lt: await Ids(Rows().filter((row) => row.key("cost").lt(five))),
        le: await Ids(Rows().filter((row) => row.key("cost").le(five))),
      },
      {
        eq: ["b"],
        ne: ["a", "c"],
        gt: ["c"],
        ge: ["b", "c"],
        lt: ["a"],
        le: ["a", "b"],
      },
    );
  });

  it("get finds no row, since no _id holds such a record", async () => {
    assert.equal(await Rows().get({ $price: 1 }).run(), undefined);
  });

  it("getAll finds the rows of one record", async () => {
    assert.deepEqual(await Ids(Rows().getAll({ $price: 1 }, "cost")), ["a"]);
  });

  it("getAll finds the rows of a list of records and other keys", async () => {
    const keys = [{ $price: 1 }, "none", { $price: 9 }];

    assert.deepEqual(await Ids(Rows().getAll(keys, "cost")), ["a", "c"]);
  });

  it("getAll finds the rows of a list that holds an expression", async () => {
    const keys = [ValueProxy.constant("none"), { $price: 5 }];

    assert.deepEqual(await Ids(Rows().getAll(keys, "cost")), ["b"]);
  });

  it("getAll finds the rows of compound keys", async () => {
    const one = ["x", { $price: 5 }];
    const several = [
      ["x", { $price: 1 }],
      ["y", { $price: 9 }],
      ["y", { $price: 1 }],
    ];

    assert.deepEqual(await Ids(Rows().getAll(one, "pair")), ["b"]);
    assert.deepEqual(await Ids(Rows().getAll(several, "pair")), ["a", "c"]);
  });

  it("between compares with its bounds", async () => {
    assert.deepEqual(
      await Ids(Rows().between("cost", { $price: 1 }, { $price: 9 })),
      ["a", "b"],
    );
  });
}
