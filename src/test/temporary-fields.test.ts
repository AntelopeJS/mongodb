import { expect } from "chai";
import { Schema } from "@antelopejs/interface-database/schema";

interface Task {
  _id: string;
  owner: string;
  team: string;
}

interface Owner {
  _id: string;
  team: string;
}

const INSTANCE = "temporary-fields-tenant";

const schema = new Schema<{ tasks: Task; owners: Owner }>("temporary-fields", {
  tasks: { fields: {}, indexes: {} },
  owners: { fields: {}, indexes: {} },
});

const tasks = () => schema.instance(INSTANCE).table("tasks");
const owners = () => schema.instance(INSTANCE).table("owners");

describe("the fields a read of another table adds to a row", () => {
  before(async () => {
    await schema.createInstance(INSTANCE).run();
    await owners()
      .insert([
        { _id: "ann", team: "red" },
        { _id: "bob", team: "blue" },
      ])
      .run();
    await tasks()
      .insert([
        { _id: "t1", owner: "ann", team: "red" },
        { _id: "t2", owner: "bob", team: "red" },
      ])
      .run();
  });

  after(async () => {
    await schema.destroyInstance(INSTANCE).run();
  });

  it("stay out of the rows a filter answers", async () => {
    const rows = await tasks()
      .filter((task) =>
        task.key("team").eq(owners().get(task.key("owner")).key("team")),
      )
      .run();

    expect(rows).to.deep.equal([
      { _id: "t1", owner: "ann", team: "red", _instance: INSTANCE },
    ]);
  });

  it("stay out of the row a join merges", async () => {
    const rows = await tasks()
      .joinInner(
        owners(),
        (task, owner) => task.key("owner").eq(owner.key("_id")),
        (task, owner) => task.merge({ ownerTeam: owner.key("team") }),
      )
      .orderBy("_id")
      .run();

    expect(rows).to.deep.equal([
      {
        _id: "t1",
        owner: "ann",
        team: "red",
        ownerTeam: "red",
        _instance: INSTANCE,
      },
      {
        _id: "t2",
        owner: "bob",
        team: "red",
        ownerTeam: "blue",
        _instance: INSTANCE,
      },
    ]);
  });
});
