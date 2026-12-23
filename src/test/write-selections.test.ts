import { expect } from "chai";
import type { Selection } from "@antelopejs/interface-database";
import { CROSS_INSTANCE, Schema } from "@antelopejs/interface-database/schema";
import { internal as mongoInternal } from "@antelopejs/interface-mongodb";

interface Task {
  _id: string;
  rank: number;
  kind: string;
  copied?: string;
}

interface Tables {
  tasks: Task;
  locks: { _id: string; owner: string };
}

const INSTANCES = ["one", "two"];
const TASKS_PER_INSTANCE = 14;
const LOW_RANKS = 6;
const MORE_THAN_ONE_WRITE = 10_050;

const schema = new Schema<Tables>("write-selections", {
  tasks: { fields: {}, indexes: { rank: {}, kind: {} } },
  locks: { fields: {}, indexes: {} },
});

function Tasks(instance: string | typeof CROSS_INSTANCE = INSTANCES[0]) {
  return schema.instance(instance).table("tasks");
}

function Locks() {
  return schema.instance(INSTANCES[0]).table("locks");
}

function taskId(instance: string, rank: number): string {
  return `${instance}-${rank}`;
}

function ids(...ranks: number[]): string[] {
  return ranks.map((rank) => taskId(INSTANCES[0], rank));
}

function tasksFromLastRank(instance: string, count: number): Task[] {
  return Array.from({ length: count }, (_, position) => {
    const rank = count - position;
    return {
      _id: taskId(instance, rank),
      rank,
      kind: rank <= LOW_RANKS ? "low" : "high",
    };
  });
}

const tasks = INSTANCES.flatMap((instance) =>
  tasksFromLastRank(instance, TASKS_PER_INSTANCE),
);
const everyRank = Array.from({ length: TASKS_PER_INSTANCE }, (_, i) => i + 1);

async function store() {
  await Tasks(CROSS_INSTANCE).delete().run();
  for (const instance of INSTANCES) {
    await Tasks(instance)
      .insert(tasksFromLastRank(instance, TASKS_PER_INSTANCE))
      .run();
  }
}

async function changedIds(): Promise<string[]> {
  const stored = await Tasks(CROSS_INSTANCE).run();
  const untouched = new Set(
    stored.filter((task) => task.rank > 0).map((task) => task._id),
  );
  return tasks.map((task) => task._id).filter((id) => !untouched.has(id));
}

async function dropConnectionOfNextWrite(): Promise<void> {
  const client = await mongoInternal.client;
  await client.db("admin").command({
    configureFailPoint: "failCommand",
    mode: { times: 1 },
    data: { failCommands: ["update", "findAndModify"], closeConnection: true },
  });
}

interface SelectedTasks {
  of: string;
  select: () => Selection<Task>;
  expected: string[];
  isCrossInstance?: boolean;
}

const SELECTIONS: SelectedTasks[] = [
  {
    of: "the rows of an index key",
    select: () => Tasks().getAll("low", "kind"),
    expected: ids(1, 2, 3, 4, 5, 6),
  },
  {
    of: "the first row of a sort",
    select: () => Tasks().orderBy("rank").slice(0, 1),
    expected: ids(1),
  },
  {
    of: "a page of a descending sort",
    select: () => Tasks().orderBy("rank", "desc").slice(1, 2),
    expected: ids(12, 13),
  },
  {
    of: "a page far into a sort",
    select: () => Tasks().orderBy("rank").slice(12, 1),
    expected: ids(13),
  },
  {
    of: "the rows after an offset",
    select: () => Tasks().orderBy("rank").slice(11),
    expected: ids(12, 13, 14),
  },
  {
    of: "an empty slice",
    select: () => Tasks().orderBy("rank").slice(0, 0),
    expected: [],
  },
  {
    of: "a slice past the last row",
    select: () => Tasks().orderBy("rank").slice(50, 5),
    expected: [],
  },
  {
    of: "a slice of a filter",
    select: () =>
      Tasks()
        .filter((task) => task.key("kind").eq("high"))
        .orderBy("rank")
        .slice(1, 1),
    expected: ids(8),
  },
  {
    of: "a filter of a slice",
    select: () =>
      Tasks()
        .orderBy("rank")
        .slice(5, 3)
        .filter((task) => task.key("kind").eq("high")),
    expected: ids(7, 8),
  },
  {
    of: "a slice of a slice",
    select: () => Tasks().orderBy("rank").slice(2, 5).slice(1, 2),
    expected: ids(4, 5),
  },
  {
    of: "a slice of an index's rows",
    select: () => Tasks().getAll("low", "kind").orderBy("rank").slice(4, 9),
    expected: ids(5, 6),
  },
  {
    of: "the rows that pass every filter of its query",
    select: () => Tasks().getAll(INSTANCES[1], "_instance"),
    expected: [],
  },
  {
    of: "a slice across instances",
    select: () => Tasks(CROSS_INSTANCE).orderBy("rank").slice(0, 2),
    expected: INSTANCES.map((instance) => taskId(instance, 1)),
    isCrossInstance: true,
  },
  {
    of: "a filter that reads another table",
    select: () =>
      Tasks().filter((task) =>
        task.key("_id").ne(Locks().get(task.key("_id")).key("_id")),
      ),
    expected: ids(...everyRank.filter((rank) => rank !== 3)),
  },
];

function storeTasksBeforeEachTest(): void {
  before(async () => {
    for (const instance of INSTANCES) {
      await schema.createInstance(instance).run();
    }
    await Locks()
      .insert({ _id: ids(3)[0], owner: "ann" })
      .run();
  });

  beforeEach(store);

  after(async () => {
    for (const instance of INSTANCES) {
      await schema.destroyInstance(instance).run();
    }
  });
}

describe("a write on the rows a query selects", () => {
  storeTasksBeforeEachTest();

  for (const { of, select, expected, isCrossInstance } of SELECTIONS) {
    it(`deletes only ${of}`, async () => {
      expect(await select().delete().run()).to.equal(expected.length);
      expect(await changedIds()).to.have.members(expected);
    });

    it(`updates only ${of}`, async () => {
      expect(await select().update({ rank: 0 }).run()).to.equal(
        expected.length,
      );
      expect(await changedIds()).to.have.members(expected);
    });

    it(`updates only ${of} by function`, async () => {
      const updated = await select()
        .update((task) => ({ rank: task.key("rank").mul(-1) }))
        .run();
      expect(updated).to.equal(expected.length);
      expect(await changedIds()).to.have.members(expected);
    });

    if (isCrossInstance) {
      it(`refuses to replace ${of}`, async () => {
        const refusal = await select()
          .replace({ rank: 0 })
          .run()
          .catch((error: unknown) => error);
        expect(refusal)
          .to.be.instanceOf(Error)
          .with.property("message")
          .that.includes("requires a specific instance id");
        expect(await changedIds()).to.deep.equal([]);
      });
    } else {
      it(`replaces only ${of}`, async () => {
        expect(await select().replace({ rank: 0 }).run()).to.equal(
          expected.length,
        );
        expect(await changedIds()).to.have.members(expected);
      });
    }
  }

  it("deletes every row after an offset when one write cannot name them all", async () => {
    await Tasks().delete().run();
    await Tasks()
      .insert(tasksFromLastRank(INSTANCES[0], MORE_THAN_ONE_WRITE))
      .run();

    const deleted = await Tasks().orderBy("rank").slice(3).delete().run();

    expect(deleted).to.equal(MORE_THAN_ONE_WRITE - 3);
    const left = await Tasks().orderBy("rank").run();
    expect(left.map((task) => task._id)).to.deep.equal(ids(1, 2, 3));
  });

  it("updates each row with the value it reads in another table", async () => {
    const updated = await Tasks()
      .getAll(ids(3, 4))
      .update((task) => ({
        copied: Locks().get(task.key("_id")).key("owner"),
        rank: task.key("rank").add(1),
      }))
      .run();

    expect(updated).to.equal(2);
    const rows = await Tasks().getAll(ids(3, 4)).orderBy("rank").run();
    expect(rows).to.deep.equal([
      {
        _id: ids(3)[0],
        _instance: INSTANCES[0],
        rank: 4,
        kind: "low",
        copied: "ann",
      },
      {
        _id: ids(4)[0],
        _instance: INSTANCES[0],
        rank: 5,
        kind: "low",
        copied: null,
      },
    ]);
  });
});

describe("a replacement of the rows a query selects", () => {
  storeTasksBeforeEachTest();

  it("replaces each row whole, under its own _id and instance", async () => {
    await Tasks().getAll("low", "kind").replace({ rank: 0 }).run();

    const replaced = await Tasks(CROSS_INSTANCE)
      .filter((task) => task.key("rank").eq(0))
      .run();
    expect(replaced).to.have.deep.members(
      ids(1, 2, 3, 4, 5, 6).map((_id) => ({
        _id,
        _instance: INSTANCES[0],
        rank: 0,
      })),
    );
  });

  it("counts no row that already holds the replacement", async () => {
    const [first, second] = ids(1, 2);
    const replacement = { rank: 1, kind: "low" };

    expect(await Tasks().get(first).replace(replacement).run()).to.equal(0);
    expect(
      await Tasks().getAll([first, second]).replace(replacement).run(),
    ).to.equal(1);
  });

  it("replaces only the selected row whose _id the replacement names", async () => {
    const [first, second] = ids(1, 2);
    const replacement = { _id: second, rank: 0 };

    expect(await Tasks().get(first).replace(replacement).run()).to.equal(0);
    expect(await changedIds()).to.deep.equal([]);
    expect(
      await Tasks().getAll("low", "kind").replace(replacement).run(),
    ).to.equal(1);
    expect(await changedIds()).to.deep.equal([second]);
  });

  it("replaces one row when the connection drops under the write", async () => {
    await dropConnectionOfNextWrite();

    const [first] = ids(1);
    expect(await Tasks().get(first).replace({ rank: 0 }).run()).to.equal(1);
    expect(await changedIds()).to.deep.equal([first]);
  });
});
