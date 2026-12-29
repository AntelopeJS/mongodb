import { expect } from "chai";
import type { Document } from "mongodb";
import type { Schema } from "@antelopejs/interface-database/schema";

import { type ErpTables, Native, NativeCount, RegisterErp } from "./erp";
import {
  AdminClient,
  CLIENT_DATABASE,
  CustomerId,
  WRITER_USER,
} from "./fixture";

/** An address that may name a supplier. None of the fixture's does. */
interface ErpAddress {
  supplier: string;
}

let erp: Schema<ErpTables>;

/** The documents the module's last read of `collection` examined, those of its joins included. */
async function LastDocumentsRead(collection: string): Promise<number> {
  const admin = await AdminClient();
  try {
    const [entry] = await admin
      .db(CLIENT_DATABASE)
      .collection("system.profile")
      .find({
        user: `${WRITER_USER}@${CLIENT_DATABASE}`,
        "command.aggregate": collection,
      })
      .sort({ ts: -1 })
      .limit(1)
      .toArray();
    return Number(entry?.docsExamined);
  } finally {
    await admin.close();
  }
}

function Orders() {
  return erp.instance().table("orders");
}

/** What the profiler of MongoDB says of the last aggregation over `collection` of the shape `command`. */
async function LastReadOver(
  collection: string,
  command: Document = {},
): Promise<Document> {
  const admin = await AdminClient();
  try {
    const [entry] = await admin
      .db(CLIENT_DATABASE)
      .collection("system.profile")
      .find({
        user: `${WRITER_USER}@${CLIENT_DATABASE}`,
        "command.aggregate": collection,
        ...command,
      })
      .sort({ ts: -1 })
      .limit(1)
      .toArray();
    return entry ?? {};
  } finally {
    await admin.close();
  }
}

async function LastPlanOver(
  collection: string,
  stage: "$match" | "$sort",
  field: string,
): Promise<string> {
  const entry = await LastReadOver(collection, {
    [`command.pipeline.0.${stage}.${field}`]: { $exists: true },
  });
  return String(entry.planSummary);
}

describe("comparisons an external collection's indexes serve", () => {
  const customer = CustomerId(0);

  before(async () => {
    erp = await RegisterErp();
  });

  it("filters orders by a customer's hex _id, the string-stored ones included, through the index", async () => {
    const rows = await Orders()
      .filter((row) => row.key("customerId").eq(customer.toHexString()))
      .run();
    const native = await NativeCount("orders", {
      customerId: { $in: [customer, customer.toHexString()] },
    });
    const stringStored = await NativeCount("orders", {
      customerId: customer.toHexString(),
    });
    expect(rows).to.have.length(native);
    expect(stringStored).to.be.greaterThan(0).and.lessThan(native);
    expect(
      rows.every((row) => row.customerId === customer.toHexString()),
    ).to.equal(true);
    expect(await LastPlanOver("orders", "$match", "customerId")).to.contain(
      "IXSCAN { customerId: 1 }",
    );
  });

  it("sorts on a field an index of the collection leads with through that index", async () => {
    const customers = erp.instance().table("customers");
    const rows = await customers.orderBy("email").slice(0, 10).run();

    expect(rows).to.have.length(10);
    expect(await LastPlanOver("customers", "$sort", "email")).to.contain(
      "IXSCAN { email: 1 }",
    );
  });

  it("answers getAll on the customerId index with both stored forms", async () => {
    const rows = await Orders()
      .getAll([customer.toHexString()], "customerId")
      .run();
    expect(rows).to.have.length(
      await NativeCount("orders", {
        customerId: { $in: [customer, customer.toHexString()] },
      }),
    );
  });

  it("reads through its index only the documents of a range, not the whole collection", async () => {
    const customers = erp.instance().table("customers");
    const rows = await customers
      .filter((row) =>
        row.key("email").ge("user199").and(row.key("email").lt("user1995")),
      )
      .run();
    const read = await LastReadOver("customers");

    expect(rows).to.have.length(
      await NativeCount("customers", {
        email: { $gte: "user199", $lt: "user1995" },
      }),
    );
    expect(rows).to.not.have.length(0);
    expect(read.docsExamined).to.be.at.most(rows.length + 1);
  });

  it("reads the other side of a join on _id by its key, once for each row", async () => {
    const rows = await Orders()
      .orderBy("_id")
      .slice(0, 5)
      .join(
        erp.instance().table("customers"),
        (order, other) => order.key("customerId").eq(other.key("_id")),
        (order, other) => ({
          order: order.key("_id"),
          name: other.key("name"),
        }),
      )
      .run();
    const read = await LastReadOver("orders");

    expect(rows.map((row) => row.name)).to.deep.equal(
      [0, 7, 14, 21, 28].map((index) => `Customer ${index}`),
    );
    expect(read.docsExamined).to.be.at.most(2 * rows.length);
  });

  it("joins on a UUID _id without reading the collection for a row that lacks the key", async () => {
    const PAGE = 5;
    const rows = await erp
      .instance()
      .table("customers")
      .orderBy("_id")
      .slice(0, PAGE)
      .map((row) => ({
        supplier: erp
          .instance()
          .table("suppliers")
          .get(row.key("address").cast<ErpAddress>().key("supplier"))
          .key("name", "none"),
      }))
      .run();

    expect(rows).to.deep.equal(Array(PAGE).fill({ supplier: "none" }));
    expect(await LastDocumentsRead("customers")).to.equal(PAGE);
  });

  it("uses an index for a single-key get and a compound equality under a sort", async () => {
    const found = await erp
      .instance()
      .table("customers")
      .get(customer.toHexString())
      .run();
    expect(found?._id).to.equal(customer.toHexString());
    const byId = await LastReadOver("customers");
    expect(byId.docsExamined).to.be.at.most(1);

    const paid = await Orders()
      .filter((row) => row.key("status").eq("paid"))
      .orderBy("orderedAt", "desc")
      .slice(0, 5)
      .run();
    expect(paid).to.have.length(5);
    expect(paid.every((row) => row.status === "paid")).to.equal(true);
    expect(await LastPlanOver("orders", "$match", "status")).to.contain(
      "IXSCAN { status: 1, orderedAt: -1 }",
    );
  });
});

describe("reductions on an external collection's number fields", () => {
  before(async () => {
    erp = await RegisterErp();
  });

  it("sums a Decimal128 total exactly and converts the sum once", async () => {
    const [native] = await Native("orders", [
      { $group: { _id: null, sum: { $sum: "$total" } } },
    ]);
    expect(await Orders().sum("total").run()).to.equal(
      Number(native.sum.toString()),
    );
  });

  it("averages, and takes the minimum and maximum of, a number field whose stray string reads null", async () => {
    const products = erp.instance().table("products");
    const [native] = await Native("products", [
      { $match: { $expr: { $isNumber: "$price" } } },
      {
        $group: {
          _id: null,
          avg: { $avg: "$price" },
          max: { $max: "$price" },
          min: { $min: "$price" },
        },
      },
    ]);
    expect(await products.avg("price").run()).to.equal(native.avg);
    expect(await products.max("price").run()).to.equal(native.max);
    expect(await products.min("price").run()).to.equal(native.min);
    expect(await products.getAll(["SKU-legacy"]).min("price").run()).to.equal(
      null,
    );
  });
});
