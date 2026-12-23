import { Schema } from "@antelopejs/interface-database/schema";

import {
  FieldNameCases,
  PRICED_ROWS,
  PRICED_TABLE,
  type PricedRow,
} from "./field-name-cases";

const INSTANCE = "one";

const schema = new Schema<{ priced: PricedRow }>("field-names", {
  priced: PRICED_TABLE,
});

function Rows() {
  return schema.instance(INSTANCE).table("priced");
}

describe("a record with a field name such as $price", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await Rows().insert(PRICED_ROWS).run();
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  FieldNameCases(Rows);
});
