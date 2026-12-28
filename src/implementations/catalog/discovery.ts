import type {
  CatalogInfo,
  RelationDescription,
  RelationKey,
  RelationSummary,
  RelationWrites,
} from "@antelopejs/interface-database-catalog";
import type {
  CollectionInfo,
  Db,
  Document,
  IndexDescriptionInfo,
} from "mongodb";

import { GetDatabase } from "../../connection";
import {
  type KeyClass,
  type KeyFinding as Finding,
  KeyOf,
} from "../database/external-descriptor";
import { KindOf, ReadEnds, ValidatorOf } from "../database/external-probe";
import { isDocument, isString } from "../database/utils";
import { DescribeColumns } from "./columns";
import { type Source, SourceFor } from "./measures";

const SYSTEM_PREFIX = "system.";
/** The index MongoDB makes on every `_id`, which it lists without `unique`. */
const ID_INDEX = "_id_";
/** The key a text index holds beside its text, which names no field. */
const TEXT_TERM_WEIGHT = "_ftsx";
const READ_ACTION = "find";
const WRITE_ACTIONS: Record<keyof RelationWrites, string> = {
  insert: "insert",
  update: "update",
  delete: "remove",
};

interface Privilege {
  resource: { db?: string; collection?: string; anyResource?: boolean };
  actions: string[];
}

/** A collection or view of the configured database, as `listCollections` answers it. */
export interface ListedRelation {
  db: Db;
  info: CollectionInfo;
  privileges: Privilege[];
}

/** A relation in full, with the key type class and the documents its description was read from. */
export interface DescribedRelation {
  /** The key type class, when both ends of the `_id` index share one. */
  key?: KeyClass;
  source: Source;
  description: RelationDescription;
}

/** The name of the first user the connection authenticated as, or `""` when none is. */
export function AuthenticatedRole(status: Document): string {
  const users: unknown = status.authInfo?.authenticatedUsers;
  const user: unknown = Array.isArray(users) ? users.at(0) : undefined;
  const name: unknown = isDocument(user) ? user.user : undefined;
  return isString(name) ? name : "";
}

function isPrivilege(value: unknown): value is Privilege {
  if (!isDocument(value)) {
    return false;
  }
  const resource: unknown = value.resource;
  const actions: unknown = value.actions;
  if (!isDocument(resource) || !Array.isArray(actions)) {
    return false;
  }
  const db: unknown = resource.db;
  const collection: unknown = resource.collection;
  const anyResource: unknown = resource.anyResource;
  return (
    actions.every(isString) &&
    (db === undefined || isString(db)) &&
    (collection === undefined || isString(collection)) &&
    (anyResource === undefined || typeof anyResource === "boolean")
  );
}

export async function ReadInfo(): Promise<CatalogInfo> {
  const db = await GetDatabase();
  const build = await db.admin().command({ buildInfo: 1 });
  const status = await db.command({ connectionStatus: 1 });
  return {
    engine: "mongodb",
    version: String(build.version),
    database: db.databaseName,
    role: AuthenticatedRole(status),
  };
}

/**
 * What a connection with no authenticated user may do once its catalog reads succeeded: the
 * server runs without access control, so every write is allowed.
 */
const UNRESTRICTED: Privilege = {
  resource: { anyResource: true },
  actions: Object.values(WRITE_ACTIONS),
};

/**
 * The privileges of the authenticated user, or {@link UNRESTRICTED} when none is: called after
 * `listCollections` succeeded, which a server with access control on refuses to an
 * unauthenticated connection.
 */
async function Privileges(db: Db): Promise<Privilege[]> {
  const status = await db.command({
    connectionStatus: 1,
    showPrivileges: true,
  });
  const users: unknown = status.authInfo?.authenticatedUsers;
  if (Array.isArray(users) && users.length === 0) {
    return [UNRESTRICTED];
  }
  const privileges: unknown = status.authInfo?.authenticatedUserPrivileges;
  return Array.isArray(privileges) ? privileges.filter(isPrivilege) : [];
}

/** Every collection and view of `db` the connection lists, `system.*` left out, in name order. */
export async function ReadRelations(
  db: Db,
  names?: string[],
): Promise<ListedRelation[]> {
  const filter = names ? { name: { $in: names } } : {};
  const infos = await db.listCollections(filter, { nameOnly: false }).toArray();
  const privileges = await Privileges(db);
  return infos
    .filter((info) => !info.name.startsWith(SYSTEM_PREFIX))
    .sort((left, right) => left.name.localeCompare(right.name))
    .map((info) => ({ db, info, privileges }));
}

export function RelationName(relation: ListedRelation): string {
  return `${relation.db.databaseName}.${relation.info.name}`;
}

function Allows(relation: ListedRelation, action: string): boolean {
  const { databaseName } = relation.db;
  return relation.privileges.some(
    (privilege) =>
      privilege.actions.includes(action) &&
      (privilege.resource.anyResource === true ||
        ((privilege.resource.db === databaseName ||
          privilege.resource.db === "") &&
          (privilege.resource.collection === relation.info.name ||
            privilege.resource.collection === ""))),
  );
}

/** Whether the connection may read the relation's documents. */
export function Reads(relation: ListedRelation): boolean {
  return Allows(relation, READ_ACTION);
}

/** Which writes the connection may run on the relation; none on a view. */
export function Writes(relation: ListedRelation): RelationWrites {
  const isView = KindOf(relation.info) === "view";
  return {
    insert: !isView && Allows(relation, WRITE_ACTIONS.insert),
    update: !isView && Allows(relation, WRITE_ACTIONS.update),
    delete: !isView && Allows(relation, WRITE_ACTIONS.delete),
  };
}

const UNREADABLE = "the connected account cannot read it";

/** The key type class of a listed relation, or why it has none. */
async function KeyFinding(relation: ListedRelation): Promise<Finding> {
  if (!Reads(relation)) {
    return { reason: UNREADABLE };
  }
  const kind = KindOf(relation.info);
  const ends =
    kind === "collection"
      ? await ReadEnds(relation.db.collection(relation.info.name))
      : undefined;
  return KeyOf({ kind, ends });
}

const PRIMARY_KEY: RelationKey = { columns: ["_id"], source: "primary" };

/**
 * One relation's summary: a view is a `view`, and a collection, time-series included, a
 * `table`; its key is `_id` when both ends of the `_id` index share one type class. One the account
 * cannot read is unmappable, since registration refuses it. It reads the finding and the source it
 * is not given, and never counts the rows of a view.
 */
export async function Summarize(
  relation: ListedRelation,
  finding?: Finding,
  source?: Source,
): Promise<RelationSummary> {
  const kind = KindOf(relation.info);
  const { key } = finding ?? (await KeyFinding(relation));
  const { estimatedRows } =
    kind === "view"
      ? { estimatedRows: null }
      : (source ?? (await SourceFor(relation.info.name)));
  return {
    schema: relation.db.databaseName,
    name: relation.info.name,
    kind: kind === "view" ? "view" : "table",
    estimatedRows,
    estimate: estimatedRows === null ? null : "statistics",
    key: key ? PRIMARY_KEY : null,
    ...(!Reads(relation) && { unmappable: UNREADABLE }),
    writes: Writes(relation),
    comment: ValidatorOf(relation.info)?.description ?? null,
  };
}

/** The fields of an index. A text index keeps the names of its text fields in its weights. */
function IndexColumns(index: IndexDescriptionInfo): string[] {
  return Object.entries(index.key).flatMap(([field, kind]) => {
    if (kind === "text") {
      return Object.keys(index.weights ?? {});
    }
    return field === TEXT_TERM_WEIGHT && index.weights ? [] : [field];
  });
}

async function Indexes(relation: ListedRelation) {
  if (KindOf(relation.info) === "view") {
    return [];
  }
  const indexes = await relation.db.collection(relation.info.name).indexes();
  return indexes.map((index) => ({
    name: index.name ?? "",
    columns: IndexColumns(index),
    unique: index.unique === true || index.name === ID_INDEX,
  }));
}

/** One relation in full: its summary, its fields from the validator and a sample, its indexes. */
export async function DescribeRelation(
  relation: ListedRelation,
): Promise<DescribedRelation> {
  const finding = await KeyFinding(relation);
  const source = await SourceFor(relation.info.name);
  return {
    key: finding.key,
    source,
    description: {
      ...(await Summarize(relation, finding, source)),
      columns: await DescribeColumns(
        RelationName(relation),
        source,
        ValidatorOf(relation.info),
        finding,
      ),
      indexes: await Indexes(relation),
      references: [],
      referencedBy: [],
    },
  };
}
