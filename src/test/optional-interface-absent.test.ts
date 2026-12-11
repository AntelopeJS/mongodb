import { expect } from "chai";
import { spawnSync } from "node:child_process";
import path from "node:path";

const INDEX = path.resolve(__dirname, "..", "index.js");
const HIDE_OPTIONAL_PACKAGE = `
const Module = require("node:module");
const load = Module._load;
Module._load = function (request, ...rest) {
  if (request.startsWith("@antelopejs/interface-mongodb")) {
    const error = new Error("Cannot find module '" + request + "'");
    error.code = "MODULE_NOT_FOUND";
    throw error;
  }
  return load.call(this, request, ...rest);
};
require(process.argv[1]);
`;

describe("Module load without the optional interface-mongodb package", () => {
  it("loads the entry point when the package is not installed", () => {
    const result = spawnSync(
      process.execPath,
      ["-e", HIDE_OPTIONAL_PACKAGE, INDEX],
      { encoding: "utf8" },
    );
    expect(result.stderr).to.equal("");
    expect(result.status).to.equal(0);
  });
});
