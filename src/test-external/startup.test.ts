import { expect } from "chai";
import type { MongoClient } from "mongodb";
import { internal as mongoInternal } from "@antelopejs/interface-mongodb";

import { GetOptions, type Options, SetOptions } from "../config";
import { AssertReadOnlyCommands } from "./erp";
import { AdminClient, CLIENT_DATABASE } from "./fixture";

const PROFILE_ALL = 2;

function ExternalWith(overrides: Options): Options {
  return { ...GetOptions(), mode: "external", ...overrides };
}

describe("an external instance at startup", () => {
  let admin: MongoClient;

  before(async () => {
    admin = await AdminClient();
  });

  after(async () => {
    await admin.close();
  });

  it("sends the client's database no write and no structure command", async () => {
    const profiler = await admin.db(CLIENT_DATABASE).command({ profile: -1 });
    expect(profiler.was).to.equal(PROFILE_ALL);
    await AssertReadOnlyCommands(admin);
  });

  it("does not publish its client through interface-mongodb", () => {
    expect(mongoInternal.connected).to.equal(false);
  });
});

describe("external configuration", () => {
  let configured: Options;

  beforeEach(() => {
    configured = { ...GetOptions() };
  });

  afterEach(() => {
    SetOptions(configured);
  });

  for (const option of ["url", "database"] as const) {
    it(`refuses to resolve without ${option}, rather than falling back to localhost`, () => {
      for (const missing of [undefined, "", "  "]) {
        expect(() => SetOptions(ExternalWith({ [option]: missing }))).to.throw(
          `mode "external" needs a non-empty config.${option}`,
        );
      }
    });
  }

  it("refuses an unknown mode by name", () => {
    const foreign: Options = { ...configured };
    Reflect.set(foreign, "mode", "foreign");
    expect(() => SetOptions(foreign)).to.throw("received foreign");
  });

  it("refuses options.retryWrites by name", () => {
    expect(() =>
      SetOptions(ExternalWith({ options: { retryWrites: true } })),
    ).to.throw('options.retryWrites cannot be set with mode "external"');
  });

  it("refuses a statementTimeoutMs that is not a positive safe integer", () => {
    for (const refused of [0, -1, 1.5, Number.NaN]) {
      expect(() =>
        SetOptions(ExternalWith({ statementTimeoutMs: refused })),
      ).to.throw("statementTimeoutMs must be a positive safe integer");
    }
  });
});
