import { Schema } from "@antelopejs/interface-database/schema";

import {
  FieldNameCases,
  PRICED_ROWS,
  PRICED_TABLE,
  type PricedRow,
} from "./field-name-cases";
import { useInstanceRows } from "./instance-hooks";

const INSTANCE = "one";

const schema = new Schema<{ priced: PricedRow }>("field-names", {
  priced: PRICED_TABLE,
});

function Rows() {
  return schema.instance(INSTANCE).table("priced");
}

describe("a record with a field name such as $price", () => {
  useInstanceRows(schema, INSTANCE, "priced", PRICED_ROWS);

  FieldNameCases(Rows);
});
