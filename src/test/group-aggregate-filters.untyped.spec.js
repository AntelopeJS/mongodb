import assert from "node:assert/strict";
import { Schema } from "@antelopejs/interface-database/schema";

const INSTANCE = "one";

const schema = new Schema("group-aggregate-filters", {
  invoices: { fields: {}, indexes: { currency: {}, tags: {} } },
});
const invoices = () => schema.instance(INSTANCE).table("invoices");
describe("a filter or a map of a group that reads an aggregate of the group", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await invoices()
      .insert([
        { _id: "a", currency: "EUR", total: 500, updatedAt: 1, tags: [1, 9] },
        { _id: "b", currency: "EUR", total: 0, updatedAt: 3, tags: [5] },
        { _id: "c", currency: "EUR", total: 0, updatedAt: 2, tags: [4] },
        { _id: "d", currency: "USD", total: 0, updatedAt: 4, tags: [0] },
      ])
      .run();
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  it("counts the rows that match it", async () => {
    const result = await invoices()
      .group("currency", (rows, currency) => ({
        currency,
        all: rows.count(),
        aboveAverage: rows
          .filter((row) => row.key("total").gt(rows.avg("total")))
          .count(),
        beforeZeroAverage: rows
          .filter((row) =>
            row
              .key("updatedAt")
              .lt(
                rows.filter((zero) => zero.key("total").eq(0)).avg("updatedAt"),
              ),
          )
          .count(),
        belowDistinct: rows
          .filter((row) => row.key("total").lt(rows.count("total")))
          .count(),
        gaps: rows.map((row) => row.key("total").sub(rows.max("total"))).sum(),
      }))
      .run();
    assert.deepEqual(
      new Set(result),
      new Set([
        {
          currency: "EUR",
          all: 3,
          aboveAverage: 1,
          beforeZeroAverage: 2,
          belowDistinct: 2,
          gaps: -1000,
        },
        {
          currency: "USD",
          all: 1,
          aboveAverage: 0,
          beforeZeroAverage: 0,
          belowDistinct: 1,
          gaps: 0,
        },
      ]),
    );
  });

  it("keeps the rows in the order of the query", async () => {
    const result = await invoices()
      .orderBy("updatedAt", "desc")
      .group("currency", (rows, currency) => ({
        currency,
        below: rows
          .filter((row) => row.key("total").lt(rows.max("total")))
          .map((row) => row.key("_id")),
      }))
      .run();
    assert.deepEqual(
      new Set(result),
      new Set([
        { currency: "EUR", below: ["b", "c"] },
        { currency: "USD", below: [] },
      ]),
    );
  });

  it("reads the rows of its own group when the group key is an array", async () => {
    const result = await invoices()
      .group("tags", (rows) =>
        rows
          .filter((row) => row.key("updatedAt").ge(rows.avg("updatedAt")))
          .count(),
      )
      .run();
    assert.deepEqual(result, [1, 1, 1, 1]);
  });
});

describe("a filter of a group that no aggregate of the group can answer", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  it("is refused when it reads a row of the group, instead of counting zero", async () => {
    await assert.rejects(
      invoices()
        .group("currency", (rows) => ({
          below: rows
            .filter((row) =>
              row
                .key("total")
                .lt(rows.orderBy("updatedAt", "asc").nth(0).key("total")),
            )
            .count(),
        }))
        .run(),
      { message: /^Unsupported group mapper: / },
    );
  });

  it("is refused when its aggregate depends on the filtered row, instead of counting zero", async () => {
    await assert.rejects(
      invoices()
        .group("currency", (rows) => ({
          earlier: rows
            .filter((row) =>
              row
                .key("total")
                .gt(
                  rows
                    .filter((other) =>
                      other.key("updatedAt").lt(row.key("updatedAt")),
                    )
                    .count(),
                ),
            )
            .count(),
        }))
        .run(),
      { message: /^Unsupported group mapper: / },
    );
  });
});
