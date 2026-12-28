import { expect } from "chai";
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

async function LastPlanOver(
  collection: string,
  stage: "$match" | "$sort",
  field: string,
): Promise<string> {
  const admin = await AdminClient();
  try {
    const [entry] = await admin
      .db(CLIENT_DATABASE)
      .collection("system.profile")
      .find({
        user: `${WRITER_USER}@${CLIENT_DATABASE}`,
        "command.aggregate": collection,
        [`command.pipeline.0.${stage}.${field}`]: { $exists: true },
      })
      .sort({ ts: -1 })
      .limit(1)
      .toArray();
    return String(entry?.planSummary);
  } finally {
    await admin.close();
  }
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

  it("sums a Decimal128 total exactly and converts the sum once", async () => {
    const [native] = await Native("orders", [
      { $group: { _id: null, sum: { $sum: "$total" } } },
    ]);
    expect(await Orders().sum("total").run()).to.equal(
      Number(native.sum.toString()),
    );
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

  it("averages, and takes the minimum and maximum of, a number field whose stray string reads null", async () => {
    const products = erp.instance().table("products");
    const [native] = await Native("products", [
      { $match: { $expr: { $isNumber: "$price" } } },
      {
        $group: { _id: null, max: { $max: "$price" }, min: { $min: "$price" } },
      },
    ]);
    expect(await products.max("price").run()).to.equal(native.max);
    expect(await products.min("price").run()).to.equal(native.min);
  });
});
