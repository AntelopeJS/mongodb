import { expect } from "chai";

import type {
  DeclaredKind,
  ExternalCollection,
  KeyClass,
} from "../implementations/database/external-descriptor";
import {
  ComparesNatively,
  SortsNatively,
} from "../implementations/database/external-read";

function externalCollection(
  fields: Record<string, { kind: DeclaredKind; nativeTypes: string[] }>,
  key?: KeyClass,
): ExternalCollection {
  return {
    collection: "items",
    collated: false,
    key,
    fields: Object.fromEntries(
      Object.entries(fields).map(([field, spec]) => [
        field,
        { field, ...spec },
      ]),
    ),
    sortKeys: [],
  };
}

describe("native sorting and range comparisons on external fields", () => {
  const keyed = externalCollection(
    {
      plain: { kind: "string", nativeTypes: ["string"] },
      oid: { kind: "string", nativeTypes: ["objectId"] },
      mixed: { kind: "string", nativeTypes: ["string", "objectId"] },
      amount: { kind: "number", nativeTypes: ["int", "double", "decimal"] },
      strayAmount: { kind: "number", nativeTypes: ["int", "string"] },
      flag: { kind: "boolean", nativeTypes: ["bool"] },
      created: { kind: "date", nativeTypes: ["date"] },
      emptyObj: { kind: "object", nativeTypes: [] },
      emptyArr: { kind: "array", nativeTypes: [] },
      emptyAny: { kind: "any", nativeTypes: [] },
    },
    "objectId",
  );

  it("sorts natively on _id when keyed, on pure string or ObjectId fields, and on matching scalars", () => {
    expect(SortsNatively(keyed, ["_id"])).to.equal(true);
    expect(SortsNatively(externalCollection({}), ["_id"])).to.equal(false);
    expect(
      SortsNatively(keyed, ["plain", "oid", "amount", "flag", "created"]),
    ).to.equal(true);
    expect(SortsNatively(keyed, ["mixed"])).to.equal(false);
    expect(SortsNatively(keyed, ["strayAmount"])).to.equal(false);
    expect(SortsNatively(keyed, ["emptyObj"])).to.equal(false);
    expect(SortsNatively(keyed, ["emptyArr"])).to.equal(false);
    expect(SortsNatively(keyed, ["emptyAny"])).to.equal(false);
    expect(SortsNatively(keyed, ["undeclared"])).to.equal(false);
  });

  it("compares natively on string _id and matching scalar fields, not ObjectId fields", () => {
    expect(ComparesNatively(keyed, "_id")).to.equal(false);
    expect(ComparesNatively(externalCollection({}, "string"), "_id")).to.equal(
      true,
    );
    expect(ComparesNatively(keyed, "plain")).to.equal(true);
    expect(ComparesNatively(keyed, "oid")).to.equal(false);
    expect(ComparesNatively(keyed, "amount")).to.equal(true);
    expect(ComparesNatively(keyed, "strayAmount")).to.equal(false);
    expect(ComparesNatively(keyed, "flag")).to.equal(true);
    expect(ComparesNatively(keyed, "created")).to.equal(true);
  });
});
