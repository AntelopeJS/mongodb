import { expect } from "chai";
import type { Schema } from "@antelopejs/interface-database/schema";

import { type ErpTables, RegisterErp } from "./erp";
import { CustomerId } from "./fixture";

const CUSTOMER = CustomerId(21).toHexString();

describe("an external write by key behind a filter that converts the rows", () => {
  let erp: Schema<ErpTables>;

  function Named(name: string) {
    return erp
      .instance()
      .table("customers")
      .filter((row) => row.key("name").match(`^${name}$`))
      .get(CUSTOMER);
  }

  before(async () => {
    erp = await RegisterErp();
  });

  it("updates and deletes the row the filter keeps, and no other", async () => {
    expect(await Named("Customer 2").delete().run()).to.equal(0);
    const updated = await Named("Customer 21").update({ name: "Moved" }).run();
    expect(updated).to.equal(1);
    expect(await Named("Moved").delete().run()).to.equal(1);
    const left = await erp.instance().table("customers").get(CUSTOMER).run();
    expect(left).to.equal(undefined);
  });
});
