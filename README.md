<a href="https://github.com/AntelopeJS/antelopejs"><img data-illustration src="./.github/readme/strip.svg" width="100%" alt="PROVIDER · MONGODB: part of AntelopeJS, hexagonal architecture beyond your own code. A glowing button reads Star AntelopeJS."></a>

<div align="center">

# `@antelopejs/mongodb`

<a href="https://www.npmjs.com/package/@antelopejs/mongodb"><img data-illustration alt="npm" src="https://img.shields.io/npm/v/@antelopejs/mongodb?style=for-the-badge&labelColor=000000&color=000000"></a> <a href="./LICENSE"><img data-illustration alt="License" src="https://img.shields.io/npm/l/@antelopejs/mongodb?style=for-the-badge&labelColor=000000&color=000000"></a> <a href="https://discord.gg/g4pFt6eXqu"><img data-illustration alt="Discord" src="https://img.shields.io/badge/Discord-18181B?logo=discord&style=for-the-badge&color=000000"></a> <a href="https://interfaces.antelopejs.com/docs/database"><img data-illustration alt="Documentation" src="https://img.shields.io/badge/Docs-18181B?style=for-the-badge&color=000000"></a> <a href="https://github.com/AntelopeJS/antelopejs"><img data-illustration alt="Star AntelopeJS" src="https://img.shields.io/github/stars/AntelopeJS/antelopejs?label=Star%20AntelopeJS&style=for-the-badge&labelColor=000000&color=000000&logo=github"></a>

**The MongoDB backend of AntelopeJS. It runs the database interface's queries on MongoDB with the official driver.**

[Documentation](https://interfaces.antelopejs.com/docs/database) · [Interfaces](#interfaces) · [All interfaces and providers](https://github.com/AntelopeJS/antelopejs#ecosystem)

</div>

The MongoDB backend of AntelopeJS. It runs the queries of the database interface on MongoDB with the official [`mongodb`](https://github.com/mongodb/node-mongodb-native) driver, and gives that driver's client to modules that need it directly.

## Interfaces

| Interface                                                                                            | Documentation                                                          |
| ---------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| [`@antelopejs/interface-database`](https://github.com/AntelopeJS/interface-database)                 | [Database](https://interfaces.antelopejs.com/docs/database)            |
| [`@antelopejs/interface-mongodb`](https://github.com/AntelopeJS/interface-mongodb)                   | [MongoDB](https://interfaces.antelopejs.com/docs/mongodb/introduction) |
| [`@antelopejs/interface-database-catalog`](https://github.com/AntelopeJS/interface-database-catalog) | [External mode](docs/external-mode.md#the-catalog)                     |

The database interface pages document schemas, tables, queries, change feeds, and atomic mutations.

## Install

```bash
ajs project modules add @antelopejs/mongodb
```

The command writes the default configuration of the module. It connects to `mongodb://localhost:27017` and uses the database `antelopejs`.

## Configuration

```typescript [antelope.config.ts]
import { defineConfig } from "@antelopejs/interface-core/config";

export default defineConfig({
  name: "my-project",
  modules: {
    mongodb: {
      source: {
        type: "package",
        package: "@antelopejs/mongodb",
        version: "~1.10.0",
      },
      config: {
        url: "mongodb://localhost:27017/?replicaSet=rs0",
        database: "my-project",
        options: { maxPoolSize: 10 },
      },
    },
  },
  envOverrides: {
    MONGODB_URL: "modules.mongodb.config.url",
  },
});
```

| Key                  | Description                                                                                                                                                                                                            |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `url`                | MongoDB connection string.                                                                                                                                                                                             |
| `database`           | The database that holds the collections of every schema.                                                                                                                                                               |
| `options`            | Optional [`MongoClientOptions`](https://mongodb.github.io/node-mongodb-native/7.5/interfaces/MongoClientOptions.html) that the module passes to the driver.                                                            |
| `mode`               | `owned` (the default) or `external`. An owned instance creates its own collections and scopes them to instances. An external instance serves a database it did not create. See [External mode](docs/external-mode.md). |
| `statementTimeoutMs` | Optional server-side time limit of each read and write of an external instance, sent as `maxTimeMS`. It must be a positive safe integer.                                                                               |
| `catalog`            | `{ enabled?: boolean }`. Sets whether an external instance answers the catalog outside development.                                                                                                                    |

An external instance requires a non-empty `url` and `database`. It reads and writes the documents of the client's own collections and never changes their structure. See [External mode](docs/external-mode.md).

Change feeds use MongoDB change streams, which need a replica set. A single-node replica set is enough in development. A feed of one instance also needs its collection to record change stream pre-images: the module creates its collections with them, and refuses `changes()` of one instance on a collection that has none, naming the `collMod` that enables them.

## Quick start

In the module that stores data, add the database interface:

```bash
pnpm add @antelopejs/interface-database
```

Then follow the [database interface guide](https://framework.antelopejs.com/docs/guides/database) to declare a schema and query it. The same code runs on [`@antelopejs/postgres`](https://github.com/AntelopeJS/postgres) and [`@antelopejs/rethinkdb`](https://github.com/AntelopeJS/rethinkdb).

To call the driver directly instead, add `@antelopejs/interface-mongodb`:

```typescript
import { GetClient } from "@antelopejs/interface-mongodb";

const client = await GetClient();
const users = client.db("my-project").collection("users");
```

## Storage layout

- Each schema table is one collection, `<schemaId>__<table>`, that every instance of the schema shares. Each document stores its instance in `_instance`.
- `_id` is unique across instances, so use globally unique record identities.
- Each declared index `<name>` becomes a MongoDB index `<name>__i__id`. Its first field is `_instance` and its last field is `_id`. An index declared with `crossInstance: true` also gets an index `<name>__id` without `_instance`, for `CROSS_INSTANCE` queries. Without it, those queries still work, but they cannot use an index and log a warning once per index.
- Each table also gets an index `_instance` on that field alone. It serves the queries of one instance that no declared index serves. When one instance holds every row of the table, a filter or a sort on fields without an index scans the collection instead, which is faster. Each process checks the rows and the indexes of the table for this at most once a minute.
- A query that starts with `getAll` on `_id` reads its rows through the index on `_id`. So does the write of an `update`, `replace` or `delete` after a `slice`.
- `orderBy` breaks its ties on `_id`, so the pages of one sort list each row once. The `_id` at the end of each index lets that index serve the sort.
- `replace` changes every row that the query selects. Each row keeps its `_id` and its `_instance`. When the value has an `_id`, `replace` changes only the selected row that has it. `replace`, like `update`, does not count a row that already holds the value.
- `update`, `replace`, and `delete` after a `slice`, or after a filter that reads another table, first read the `_id`s of the rows the query answers, then write on them. Two such writes that run at the same time can pick the same row. Each one answers the number of rows it changed.
- An index declared with `unique: true` becomes a unique index `<name>__i` without `_id`, so a key is unique per instance. A sort on it inside one instance has no ties. The cross-instance index is never unique. A change of the flag rebuilds the index. The creation of a unique index fails while the instance holds duplicates. Schema initialization then logs the error and retries until you remove them. An instance that starts while another one builds a unique index answers no query on the schema until that index is finished. Versions up to 1.9.3 do not wait.
- When MongoDB refuses a write for a duplicate key (code 11000), on `_id` or on a unique index, the module throws the `DuplicateKeyError` of the interface with the declared index name and fields.
- Atomic mutations use a second client with `retryWrites` and `retryReads` turned off.
- `instance.batch([q1, q2]).run()` runs its queries in one MongoDB transaction, so all of them apply or none. It needs a replica set or a sharded cluster. A standalone server refuses it before its first query.
- Two batches that write the same document conflict: one of them is rolled back, then runs again from its first query, for up to two minutes. MongoDB aborts a transaction that runs for more than 60 seconds by default, so keep batches short.
- An atomic mutation in a batch uses the client of the transaction instead, and a write conflict on it runs the batch again.

Schema initialization builds the missing indexes, then drops the indexes they replace. It drops an index first only when the new one takes its name. It drops an index only in two cases. The index has a name the module gives a declared index in MongoDB (`<name>__i`, or `<name>` for a cross-instance index, with or without `__id`) but other fields or another uniqueness. Or the index has the declared fields of such an index but another uniqueness. Any other index stays, such as an index `<name>` that leads with the declared field instead of `_instance` when the index is not cross-instance. To remove an index that no schema declares, drop it by hand, for example `db.getCollection("<schemaId>__<table>").dropIndex("<name>")`.

### Upgrade from version 1.9.2 or earlier

Those versions build `<name>__i` and `<name>` without `_id`. The first start of a later version builds the new indexes, then drops the old ones. Each table keeps an index on every declared field during the change. The one exception is an index that becomes `unique: true` in that same start: it is dropped, then built again. Queries on a schema wait until its indexes are built, as on every start.

An instance that starts while another one builds the new indexes waits for them before it drops the old ones. Version 1.9.3 does not wait. When you upgrade to it, let one instance finish its first start before you start the others.

Both versions can run on one database. The older version builds its own indexes again when it starts, and the next start of the later version drops them. After a permanent return to the older version, drop the indexes whose name ends with `__id` by hand.

## When the server restarts

A query can meet a connection that the server has just ended, as in a restart or a crash. What happens then depends on the query:

- A read waits until the server is reachable, then runs again, once. It fails when the server stays away longer than the `serverSelectionTimeoutMS` of `options`, 30 seconds by default.
- An insert waits and runs again in the same way on a replica set, unless `options` turns `retryWrites` off. The driver numbers it, so MongoDB applies it once.
- A write that MongoDB cannot number, such as the `updateMany` behind `update` and the `deleteMany` behind `delete`, fails with a `MongoNetworkError` and is not sent again. An atomic mutation is not sent again either, and answers `unknown`.
- A cursor that was open fails. So does a read in a transaction of the driver's client, which `withTransaction` of the driver runs again from the start.

## Documentation

- [Database](https://interfaces.antelopejs.com/docs/database) documents the `@antelopejs/interface-database` contract that this module implements.
- [MongoDB](https://interfaces.antelopejs.com/docs/mongodb/introduction) documents the `@antelopejs/interface-mongodb` contract that this module implements.
- [External mode](docs/external-mode.md) explains how the module serves a database it did not create, and its catalog.
- [Configuration](https://framework.antelopejs.com/docs/concepts/configuration) documents module sources, `config` blocks, and config variables in `antelope.config.ts`.

## Compatibility

<!-- antelopejs-docs-compat:start -->

| Package                                  | Supported                                                   | Tested with                                                 |
| ---------------------------------------- | ----------------------------------------------------------- | ----------------------------------------------------------- |
| `@antelopejs/interface-core`             | `~0.5.1`                                                    | `0.5.5`                                                     |
| `@antelopejs/interface-database`         | `https://pkg.pr.new/@antelopejs/interface-database@66c6b66` | `https://pkg.pr.new/@antelopejs/interface-database@66c6b66` |
| `@antelopejs/interface-database-catalog` | `~0.1.1`                                                    | `0.1.2`                                                     |
| `@antelopejs/interface-mongodb`          | `~0.0.9`                                                    | `0.0.9`                                                     |

<!-- antelopejs-docs-compat:end -->

A `group` mapper field that orders or slices its rows runs them in a `$lookup` over [`$documents`](https://www.mongodb.com/docs/manual/reference/operator/aggregation/documents/), so it needs a MongoDB server release that has that stage. The [Unreleased entry of the changelog](CHANGELOG.md#unreleased) names the minimum.

`.nvmrc` sets the Node.js release for development. The `dependencies` of `package.json` set the range of the `mongodb` driver. `MONGODB_VERSION` in `src/test/antelope.test.ts` sets the MongoDB server release of the test replica set.

## Contributing

```bash
pnpm install
pnpm lint
pnpm format:check
pnpm knip
pnpm test           # build, then run the owned and external suites against an in-memory replica set
```

The tests start MongoDB with `mongodb-memory-server`, which downloads the server binary on the first run. They also run the shared conformance suite of `@antelopejs/interface-database`.

Read the [contribution guidelines](CONTRIBUTING.md) before you open a pull request.

## Part of AntelopeJS

This package belongs to [AntelopeJS](https://github.com/AntelopeJS/antelopejs), the TypeScript framework where modules depend on contracts and the application chooses the provider. The open-source back office [AntelopeJS DMS](https://github.com/AntelopeJS/dms) is built on it.

<!-- antelopejs-framework-modules:start -->

| Area         | Contracts                                                                                                                                                                                                                                                                                                                                                                                                                  | Providers                                                                                                                                                                                                                                           |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| API          | [`interface-api`](https://github.com/AntelopeJS/interface-api) · [`interface-api-util`](https://github.com/AntelopeJS/interface-api-util) · [`interface-data-api`](https://github.com/AntelopeJS/interface-data-api)                                                                                                                                                                                                       | [`api`](https://github.com/AntelopeJS/api)                                                                                                                                                                                                          |
| Auth         | [`interface-auth`](https://github.com/AntelopeJS/interface-auth)                                                                                                                                                                                                                                                                                                                                                           | [`auth-jwt`](https://github.com/AntelopeJS/auth-jwt)                                                                                                                                                                                                |
| Database     | [`interface-database`](https://github.com/AntelopeJS/interface-database) · [`interface-database-decorators`](https://github.com/AntelopeJS/interface-database-decorators) · [`interface-database-catalog`](https://github.com/AntelopeJS/interface-database-catalog) · [`interface-mongodb`](https://github.com/AntelopeJS/interface-mongodb) · [`interface-rethinkdb`](https://github.com/AntelopeJS/interface-rethinkdb) | [`postgres`](https://github.com/AntelopeJS/postgres) · [`mysql`](https://github.com/AntelopeJS/mysql) · **`mongodb`** · [`rethinkdb`](https://github.com/AntelopeJS/rethinkdb)                                                                      |
| Event store  | [`interface-event-store`](https://github.com/AntelopeJS/interface-event-store)                                                                                                                                                                                                                                                                                                                                             | [`event-store-database`](https://github.com/AntelopeJS/event-store-database) · [`clickhouse`](https://github.com/AntelopeJS/clickhouse)                                                                                                             |
| Redis        | [`interface-redis`](https://github.com/AntelopeJS/interface-redis) · [`interface-redis-scheduler`](https://github.com/AntelopeJS/interface-redis-scheduler)                                                                                                                                                                                                                                                                | [`redis`](https://github.com/AntelopeJS/redis)                                                                                                                                                                                                      |
| Email        | [`interface-email`](https://github.com/AntelopeJS/interface-email)                                                                                                                                                                                                                                                                                                                                                         | [`nodemailer`](https://github.com/AntelopeJS/nodemailer) · [`brevo`](https://github.com/AntelopeJS/brevo)                                                                                                                                           |
| File storage | [`interface-file-storage`](https://github.com/AntelopeJS/interface-file-storage)                                                                                                                                                                                                                                                                                                                                           | [`file-storage-local`](https://github.com/AntelopeJS/file-storage-local) · [`file-storage-s3`](https://github.com/AntelopeJS/file-storage-s3)                                                                                                       |
| Payments     | [`interface-payment`](https://github.com/AntelopeJS/interface-payment) · [`interface-subscriptions`](https://github.com/AntelopeJS/interface-subscriptions) · [`interface-stripe`](https://github.com/AntelopeJS/interface-stripe)                                                                                                                                                                                         | [`stripe`](https://github.com/AntelopeJS/stripe) · [`mollie`](https://github.com/AntelopeJS/mollie) · [`checkout-com`](https://github.com/AntelopeJS/checkout-com) · [`payment-subscriptions`](https://github.com/AntelopeJS/payment-subscriptions) |

<!-- antelopejs-framework-modules:end -->

## License

[Apache-2.0](LICENSE)

## Requirements

<!-- antelopejs-docs-node:start -->

This package requires Node.js `>=24`.
<!-- antelopejs-docs-node:end -->
