import { expect } from "chai";
import { createHash } from "node:crypto";
import type { Query, Stream } from "@antelopejs/interface-database";
import { CROSS_INSTANCE, Schema } from "@antelopejs/interface-database/schema";

import { GetCollection } from "../connection";
import { SelectionQuery } from "../implementations/database/selection";

interface Ticket {
  _id: string;
  status: string;
  queue: string;
  owner: string;
  tags: string[];
  note: string;
}

interface Badge {
  _id: string;
  code: string;
  serial: string;
}

interface Tables {
  tickets: Ticket;
  badges: Badge;
}

type Direction = "asc" | "desc";
type Row = Tables[keyof Tables];

const SCHEMA_ID = "sort-ties";
const TICKETS = 500;
const BADGE_INSTANCES = 50;
const BADGES_PER_INSTANCE = 10;
const PAGE = 20;
const NOTE_LENGTH = 2000;
const STATUSES = ["closed", "open", "pending"];
const OWNERS = ["ann", "bob", "cat", "dan", "eve"];
const DIRECTIONS: Direction[] = ["asc", "desc"];

const schema = new Schema<Tables>(SCHEMA_ID, {
  tickets: {
    fields: {},
    indexes: { status: {}, owner: {}, tags: { multi: true } },
  },
  badges: {
    fields: {},
    indexes: {
      code: { unique: true, crossInstance: true },
      serial: { unique: true },
    },
  },
});

/** An id whose order has nothing to do with the order the rows are inserted in. */
function id(name: string): string {
  return createHash("sha256").update(name).digest("hex");
}

const tickets: Ticket[] = Array.from({ length: TICKETS }, (_, position) => {
  const status = STATUSES[position % STATUSES.length];
  return {
    _id: id(`ticket-${position}`),
    status,
    queue: status,
    owner: OWNERS[position % OWNERS.length],
    tags: [status, STATUSES[(position + 1) % STATUSES.length]],
    note: "x".repeat(NOTE_LENGTH),
  };
});

function badges(instance: number): Badge[] {
  return Array.from({ length: BADGES_PER_INSTANCE }, (_, position) => ({
    _id: id(`badge-${instance}-${position}`),
    code: `code-${position}`,
    serial: `serial-${position}`,
  }));
}

const badgeInstances = Array.from({ length: BADGE_INSTANCES }, (_, instance) =>
  badges(instance),
);

function Tickets() {
  return schema.instance().table("tickets");
}

function Badges() {
  return schema.instance(CROSS_INSTANCE).table("badges");
}

function compare(left: string, right: string): number {
  if (left === right) return 0;
  return left < right ? -1 : 1;
}

/** The ids of `rows` ranked on `value`, ties on `_id`, both in `direction`. */
function ranked<Ranked extends Row>(
  rows: Ranked[],
  value: (row: Ranked) => string,
  direction: Direction,
): string[] {
  const sorted = [...rows].sort(
    (left, right) =>
      compare(value(left), value(right)) || compare(left._id, right._id),
  );
  return (direction === "asc" ? sorted : sorted.reverse()).map(
    (row) => row._id,
  );
}

/** How many rows the server fetches before the page is cut out of the sorted table. */
async function examinedToSort(query: Query<unknown>): Promise<number> {
  const { collection, pipeline } = await SelectionQuery.decode(query.build());
  const explain = await (
    await GetCollection(collection)
  )
    .aggregate(pipeline)
    .explain("executionStats");
  return Number(
    (explain.stages?.[0].$cursor ?? explain).executionStats.totalDocsExamined,
  );
}

type Page = (offset: number) => Promise<{ _id: string }[]>;

/** Asserts that the pages list `expected` in order, with a write to the listed tickets between two pages. */
async function expectPages(page: Page, expected: string[]) {
  const ids: string[] = [];
  for (let offset = 0; offset < expected.length; offset += PAGE) {
    const pageIds = (await page(offset)).map((row) => row._id);
    await Tickets()
      .getAll(pageIds)
      .update({ note: "y".repeat(3 * NOTE_LENGTH) })
      .run();
    ids.push(...pageIds);
  }
  expect(new Set(ids).size, "distinct rows listed").to.equal(expected.length);
  expect(ids).to.deep.equal(expected);
}

interface TicketSort {
  on: string;
  page: (rows: Stream<Ticket>, direction: Direction) => Page;
  value: (ticket: Ticket, direction: Direction) => string;
}

const TICKET_SORTS: TicketSort[] = [
  {
    on: "an index",
    page: (rows, direction) => (offset) =>
      rows.orderBy("status", direction).slice(offset, PAGE).run(),
    value: (ticket) => ticket.status,
  },
  {
    on: "a multi index",
    page: (rows, direction) => (offset) =>
      rows.orderBy("tags", direction).slice(offset, PAGE).run(),
    value: (ticket, direction) => {
      const tags = [...ticket.tags].sort(compare);
      return direction === "asc" ? tags[0] : tags[tags.length - 1];
    },
  },
  {
    on: "a field without an index",
    page: (rows, direction) => (offset) =>
      rows.orderBy("queue", direction).slice(offset, PAGE).run(),
    value: (ticket) => ticket.queue,
  },
  {
    on: "a computed field",
    page: (rows, direction) => (offset) =>
      rows
        .map((row) => row.merge({ label: row.key("status") }))
        .orderBy("label", direction)
        .slice(offset, PAGE)
        .run(),
    value: (ticket) => ticket.status,
  },
];

describe("pages of rows that share the sorted value", () => {
  before(async () => {
    await schema.createInstance().run();
    await Tickets().insert(tickets).run();
    for (const [instance, rows] of badgeInstances.entries()) {
      const instanceId = `badges-${instance}`;
      await schema.createInstance(instanceId).run();
      await schema.instance(instanceId).table("badges").insert(rows).run();
    }
  });

  it("fetch only their own rows, far into a sort on an index", async () => {
    const page = () => Tickets().orderBy("status").slice(400, 5);
    const rows = await page().run();

    expect(rows).to.have.length(5);
    expect(rows).to.deep.equal(
      await Promise.all(rows.map((row) => Tickets().get(row._id).run())),
    );
    expect(await examinedToSort(page())).to.equal(0);
  });

  after(async () => {
    for (const instanceId of await schema.listInstances().run()) {
      await schema.destroyInstance(instanceId).run();
    }
  });

  for (const direction of DIRECTIONS) {
    for (const { on, page, value } of TICKET_SORTS) {
      it(`list each row once, sorted on ${on} ${direction}`, async () => {
        await expectPages(
          page(Tickets(), direction),
          ranked(tickets, (ticket) => value(ticket, direction), direction),
        );
      });

      it(`list each row once, sorted on ${on} ${direction}, with a filter another index serves`, async () => {
        const [owner] = OWNERS;
        const owned = tickets.filter((ticket) => ticket.owner === owner);

        await expectPages(
          page(Tickets().getAll(owner, "owner"), direction),
          ranked(owned, (ticket) => value(ticket, direction), direction),
        );
      });
    }

    for (const field of ["code", "serial"] as const) {
      it(`list each row once, sorted across instances on the unique ${field} ${direction}`, async () => {
        await expectPages(
          (offset) =>
            Badges().orderBy(field, direction).slice(offset, PAGE).run(),
          ranked(badgeInstances.flat(), (badge) => badge[field], direction),
        );
      });
    }
  }
});
