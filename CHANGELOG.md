# Changelog

## v1.11.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.10.0...v1.11.0)

### ⚠️ Upgrade notes

- On an external collection, a `date` field now takes only a `Date` or an ISO 8601 text of a real day, such as `2024-01-02` or `2024-01-02T10:00:00Z`. Other text, such as `Order 5`, `2024-02-31`, `01/02/2024` or `Tue, 02 Jan 2024 10:00:00 GMT`, now refuses the write, and the error names the field. It used to store any date that JavaScript read in the text.
- On an external collection, an update that writes text to a `string` field now stores that text, also over a date that the document holds. It used to store a date read from the text, which then read as null. Documents that already hold such a date are not repaired.
- A join on `_id` of an owned table, whose other side only selects its instance or plucks fields, now runs `$sortArray`, which needs MongoDB 5.2 or later: 6.0 or later among the major releases. The join it replaces needed 5.0. Upgrade an older server before this version. Such a join also fails when one row joins more than 100 MB of whole documents.

### 🔥 Performance

- **database:** Join on _id without a query for each row ([#252](https://github.com/AntelopeJS/mongodb/pull/252))
- **database:** Decode a large reply in slices ([#255](https://github.com/AntelopeJS/mongodb/pull/255))
- **database:** Insert new rows in groups before upserting ([#260](https://github.com/AntelopeJS/mongodb/pull/260))
- **external:** List the collections of a schema in one command ([#261](https://github.com/AntelopeJS/mongodb/pull/261))
- **catalog:** Read each fact once per catalog call ([#262](https://github.com/AntelopeJS/mongodb/pull/262))
- **database:** Answer a group after a map without its working arrays ([#263](https://github.com/AntelopeJS/mongodb/pull/263))
- **database:** Read the facts of an external table together ([#264](https://github.com/AntelopeJS/mongodb/pull/264))
- **database:** Answer a page of up to 1,000 rows in one trip ([#272](https://github.com/AntelopeJS/mongodb/pull/272))
- **database:** Bound a join on a key that a row lacks ([#275](https://github.com/AntelopeJS/mongodb/pull/275))
- **database:** Serve list, prefix and default filters through an index ([#257](https://github.com/AntelopeJS/mongodb/pull/257))
- **connection:** Read every table in one listing at a warm start ([#258](https://github.com/AntelopeJS/mongodb/pull/258))
- **external:** Read ranges and joins on _id through an index ([#259](https://github.com/AntelopeJS/mongodb/pull/259))

### 🩹 Fixes

- **database:** Correct wrong answers found by a full review ([#250](https://github.com/AntelopeJS/mongodb/pull/250))
- **external:** Convert numbers and number keys exactly ([#251](https://github.com/AntelopeJS/mongodb/pull/251))
- **database:** Run the stages behind a group mapper slice on the rows it keeps ([#265](https://github.com/AntelopeJS/mongodb/pull/265))
- **database:** Answer subqueries, defaults and lists that stages behind them read ([#273](https://github.com/AntelopeJS/mongodb/pull/273))
- **catalog:** Describe nulls, arrays, indexes and unreadable collections as they are ([#276](https://github.com/AntelopeJS/mongodb/pull/276))
- **catalog:** Profile keys, far dates, NaN, binary and empty fields as they are ([#277](https://github.com/AntelopeJS/mongodb/pull/277))
- **external:** Refuse a fraction in a string field of Longs ([#268](https://github.com/AntelopeJS/mongodb/pull/268))
- **connection:** Build a unique index on a field named text as an ordered index ([#269](https://github.com/AntelopeJS/mongodb/pull/269))
- **schema:** Build at start a schema registered while the module is stopped ([#270](https://github.com/AntelopeJS/mongodb/pull/270))
- **external:** Read by key behind a filter, and any clustered collection ([#271](https://github.com/AntelopeJS/mongodb/pull/271))
- **database:** Answer no old value where a change event recorded none ([#274](https://github.com/AntelopeJS/mongodb/pull/274))
- **external:** Write the rows a query selects, and find number keys by their text ([#266](https://github.com/AntelopeJS/mongodb/pull/266))
- **external:** Compare and join a UUID as the text a row answers ([#281](https://github.com/AntelopeJS/mongodb/pull/281))
- **external:** Write only dates to a date field and text to a string field ([#267](https://github.com/AntelopeJS/mongodb/pull/267))
- **deps:** Move to interface-database 0.5 ([#283](https://github.com/AntelopeJS/mongodb/pull/283))

### 💅 Refactors

- **database:** Keep the conflict upserts and the joins of answered rows in their own files ([#280](https://github.com/AntelopeJS/mongodb/pull/280))

### 📖 Documentation

- **readme:** Size the connection pool for change feeds ([#279](https://github.com/AntelopeJS/mongodb/pull/279))

### 🏡 Chore

- **deps:** Update non-major dependencies ([#253](https://github.com/AntelopeJS/mongodb/pull/253))
- **deps:** Update pnpm to v10.34.10 ([#254](https://github.com/AntelopeJS/mongodb/pull/254))
- **deps:** Update antelopejs packages ([#256](https://github.com/AntelopeJS/mongodb/pull/256))

### ✅ Tests

- End the loops of a failed test, and judge a check only on what it ran ([#278](https://github.com/AntelopeJS/mongodb/pull/278))
- Remove 27 redundant tests and cut a full run from 89 s to 48 s ([#282](https://github.com/AntelopeJS/mongodb/pull/282))

### ❤️ Contributors

- Antony Rizzitelli

## v1.10.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.9.5...v1.10.0)

### 🩹 Fixes

- **database:** Count between constant bounds on the index alone ([#241](https://github.com/AntelopeJS/mongodb/pull/241))
- **database:** Read a list of ids nested in a query through _id ([#242](https://github.com/AntelopeJS/mongodb/pull/242))
- **database:** Search a shared table through the index on the instance ([#244](https://github.com/AntelopeJS/mongodb/pull/244))
- **connection:** Answer a read cut by a server restart ([#248](https://github.com/AntelopeJS/mongodb/pull/248))

### 🏡 Chore

- **deps:** Update antelopejs packages ([#249](https://github.com/AntelopeJS/mongodb/pull/249))
- **deps:** Move @types/node to 24 ([#240](https://github.com/AntelopeJS/mongodb/pull/240))

### ✅ Tests

- **probe:** Give the test servers 120 s to start ([#247](https://github.com/AntelopeJS/mongodb/pull/247))

### ❤️ Contributors

- Antony Rizzitelli

## v1.9.5

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.9.4...v1.9.5)

### 🚀 Enhancements

- **database:** Answer waitForIndexes once the schema's indexes are built ([#243](https://github.com/AntelopeJS/mongodb/pull/243))

### 📖 Documentation

- **changelog:** Upgrade notes of mongodb 1.9.4 ([#239](https://github.com/AntelopeJS/mongodb/pull/239))

### ❤️ Contributors

- Antony Rizzitelli

## v1.9.4

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.9.3...v1.9.4)

### Upgrade notes

- **Start one process of your application alone, and let its first start finish before you start the others.** Coming from 1.9.2 or earlier, the first start also rebuilds the indexes, as the upgrade notes of 1.9.3 describe. A second process on 1.9.4 now waits for the indexes that another one builds ([#229](https://github.com/AntelopeJS/mongodb/pull/229), [#236](https://github.com/AntelopeJS/mongodb/pull/236)). A process on 1.9.3 or earlier does not wait.
- **Behavior change:** `replace` changes every row that the query selects, and answers the number of rows it changed ([#231](https://github.com/AntelopeJS/mongodb/pull/231)). Up to 1.9.3, it changed one row and answered 1. A row that already holds the value counts for 0. Replacing several rows with one value that holds a unique key fails after the first row.
- **Behavior change:** a write after a `slice` changes only the rows of the slice ([#230](https://github.com/AntelopeJS/mongodb/pull/230)). Up to 1.9.3, `orderBy("n").slice(0, 1).delete()` deleted every row of the table.
- **Behavior change:** `slice(n, 0)` answers no row, on a read too ([#230](https://github.com/AntelopeJS/mongodb/pull/230)). It answered every row after `n`. A query that passes 0 to mean "no limit" must leave the count out.
- **Behavior change:** chained `orderBy` calls compose, as they do on `@antelopejs/postgres`: the last one decides, and the earlier ones break its ties ([#222](https://github.com/AntelopeJS/mongodb/pull/222)). Such a query now fails when one row holds arrays in two of the chained fields. When no index covers the merged keys, MongoDB sorts the rows in memory.
- **Behavior change:** a read without `orderBy` can answer its rows in another order ([#238](https://github.com/AntelopeJS/mongodb/pull/238)). `getAll` with a list of ids follows `_id`, and a search follows the order in which MongoDB stores the rows. To get an order that you depend on, add an `orderBy`.

### 🩹 Fixes

- **database:** A write after a slice changes only the rows of the slice ([#230](https://github.com/AntelopeJS/mongodb/pull/230))
- **database:** Replace changes every row that the query selects ([#231](https://github.com/AntelopeJS/mongodb/pull/231))
- Event store: logs and events in an opt-in database ([#233](https://github.com/AntelopeJS/mongodb/pull/233))

### 📖 Documentation

- **changelog:** Upgrade notes of mongodb 1.9.3 ([#228](https://github.com/AntelopeJS/mongodb/pull/228))
- **changelog:** Say that 1.9.3 changes the order of reads without orderBy ([#232](https://github.com/AntelopeJS/mongodb/pull/232))

### ❤️ Contributors

- Antony Rizzitelli

## v1.9.3

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.9.2...v1.9.3)

### Upgrade notes

- **The first start rebuilds indexes** ([#226](https://github.com/AntelopeJS/mongodb/pull/226)). It builds each declared index that is not unique again, with `_id` as its last key, then drops the old one. The index that `crossInstance: true` adds is never unique, so it is rebuilt too. Each table that has no index `_instance` also gets one. A start after that rebuilds nothing.
- **Queries on a schema wait until its rebuild ends.** On a table of 1,000,000 rows (326 MB), with one unique index and three others, the rebuild took 7.7 s on MongoDB 8.0.8. The indexes grew from 169 MB to 267 MB. The old and the new indexes are both on disk until the module drops the old ones.
- **Start one process of your application alone.** Let its first start finish, then start the others. A second process that starts during the rebuild drops the old indexes too early. Reads are then slow until the new indexes are built, but the early drop causes no error and loses no data.
- When a process on 1.9.2 still runs during the first start, a cursor that it has open on a dropped index fails with the MongoDB error `QueryPlanKilled` (code 175). A new query works.
- To go back to 1.9.2, start it on the same database. It builds its own indexes again at its first start, which took 4.4 s on the table above and brought the indexes to 286 MB. If you return to 1.9.3, its next start drops them. If you stay on 1.9.2, drop the indexes whose name ends with `__id` by hand.
- **Behavior change:** a read without `orderBy` can answer its rows in another order ([#226](https://github.com/AntelopeJS/mongodb/pull/226)). In 1.9.2, `getAll("paid", "status")` answered the rows in the order of their creation. It now answers them in the order of their `_id`, which is random when the module generated the `_id`. The same holds for a `filter` that compares an indexed field with one value, and for the rows that a `join`, a `group`, or a subquery reads through an index. A `slice` or an `nth` on such a read can pick other rows.
- A read of one whole instance, or a `filter` on a field without an index, can change order too when the table declares indexes. A read by `_id` or on a unique index keeps its order. So does a read of a table that declares no index, and a `CROSS_INSTANCE` read that uses no `crossInstance: true` index.
- To get an order that you depend on, add an `orderBy` on the field that holds it, for example `getAll("paid", "status").orderBy("createdAt")`.
- **Behavior change:** `orderBy` answers the rows that share the sorted value in the order of their `_id`, where 1.9.2 mostly kept the order of their creation ([#226](https://github.com/AntelopeJS/mongodb/pull/226)). When you need that order, sort on a field whose value differs for each row.
- **Behavior change:** a field name such as `$price` in a query is plain data, as `insert` and `update` already store it ([#227](https://github.com/AntelopeJS/mongodb/pull/227)). For example, `row.merge({ total: { $price: 2 } })` adds that record to the row.
- **Behavior change:** a regular expression given as a key to `get` or `getAll` is compared as a value ([#227](https://github.com/AntelopeJS/mongodb/pull/227)). To find rows by a pattern, use `match()` in a `filter`.
- **Behavior change:** a query on an index whose name starts with `$` fails ([#227](https://github.com/AntelopeJS/mongodb/pull/227)).

### 🩹 Fixes

- **orderBy:** List rows that share the sorted value once across pages ([#226](https://github.com/AntelopeJS/mongodb/pull/226))
- **database:** Read the field names of a record in a query as plain data ([#227](https://github.com/AntelopeJS/mongodb/pull/227))

### ❤️ Contributors

- Antony Rizzitelli

## v1.9.2

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.9.1...v1.9.2)

### 🔥 Performance

- **database:** Read an array of ids through the index ([#224](https://github.com/AntelopeJS/mongodb/pull/224))

### 📦 Build

- Compile with TypeScript 7 and leave compiled tests out of the package ([#223](https://github.com/AntelopeJS/mongodb/pull/223))

### 🏡 Chore

- **deps:** Update dependency @antelopejs/tooling-configs to v0.11.7 ([#215](https://github.com/AntelopeJS/mongodb/pull/215))
- **deps:** Update dependency @antelopejs/core to ~1.26.0 ([#216](https://github.com/AntelopeJS/mongodb/pull/216))
- **deps:** Update dependency mongodb to v7.9.0 [security] ([#217](https://github.com/AntelopeJS/mongodb/pull/217))
- **deps:** Update dependency @antelopejs/tooling-configs to v0.11.8 ([#218](https://github.com/AntelopeJS/mongodb/pull/218))
- **deps:** Update dependency @antelopejs/tooling-configs to v0.11.9 ([#220](https://github.com/AntelopeJS/mongodb/pull/220))
- **deps:** Update antelopejs packages ([#219](https://github.com/AntelopeJS/mongodb/pull/219))
- **deps:** Update dependency @antelopejs/tooling-configs to v0.11.10 ([#221](https://github.com/AntelopeJS/mongodb/pull/221))

### ❤️ Contributors

- Antony Rizzitelli

## v1.9.1

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.9.0...v1.9.1)

### 🩹 Fixes

- **connection:** Load interface-mongodb through a guarded dynamic import ([#214](https://github.com/AntelopeJS/mongodb/pull/214))

### 📖 Documentation

- **readme:** Select version 1.9.0 in the install range ([#212](https://github.com/AntelopeJS/mongodb/pull/212))

### 🏡 Chore

- **deps:** Update dependency @antelopejs/core to v1.25.5 ([#211](https://github.com/AntelopeJS/mongodb/pull/211))
- **deps:** Update dependency @antelopejs/tooling-configs to ~0.11.0 ([#206](https://github.com/AntelopeJS/mongodb/pull/206))
- **deps:** Update dependency mongodb to v7.8.0 [security] ([#213](https://github.com/AntelopeJS/mongodb/pull/213))

### ❤️ Contributors

- Antony Rizzitelli

## v1.9.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.15...v1.9.0)

### 🚀 Enhancements

- **deps:** Move to the mongodb driver 7 ([#201](https://github.com/AntelopeJS/mongodb/pull/201))
- **deps:** Require Node.js 20.19 for the mongodb driver 7 ([#202](https://github.com/AntelopeJS/mongodb/pull/202))

### 🩹 Fixes

- **lint:** Satisfy antelopejs(no-inherited-key-lookup) ([#198](https://github.com/AntelopeJS/mongodb/pull/198))
- **database:** Write copies of caller documents in insert and replace ([#208](https://github.com/AntelopeJS/mongodb/pull/208))
- **deps:** Depend on the stable @antelopejs/interface-database

### 📦 Build

- Bump tooling-configs to 0.10.7 and enforce a 24 hour release age ([#181](https://github.com/AntelopeJS/mongodb/pull/181))
- **ci:** Bump tooling-configs to 0.10.12 and run its sync ([#186](https://github.com/AntelopeJS/mongodb/pull/186))
- **deps:** Bump tooling-configs to 0.10.14 and run its sync ([#189](https://github.com/AntelopeJS/mongodb/pull/189))
- **deps:** Bump tooling-configs to 0.10.15 and run its sync ([#190](https://github.com/AntelopeJS/mongodb/pull/190))
- **deps:** Bump tooling-configs to 0.10.18 and core to 1.25, fix the new lint rules ([#194](https://github.com/AntelopeJS/mongodb/pull/194))
- **deps:** Move tooling-configs to ~0.10.20 ([#203](https://github.com/AntelopeJS/mongodb/pull/203))
- Promote work/2026-12-06-fix-the-bugs-and-gaps-found-in-the-2026-93556d1c to main ([#210](https://github.com/AntelopeJS/mongodb/pull/210))

### 🏡 Chore

- **deps:** Update antelopejs tooling configs ([#179](https://github.com/AntelopeJS/mongodb/pull/179))
- **deps:** Update dependency @types/node to v22.20.5 ([#182](https://github.com/AntelopeJS/mongodb/pull/182))
- **deps:** Update dependency @types/semver to v7.8.0 ([#183](https://github.com/AntelopeJS/mongodb/pull/183))
- **deps:** Update dependency eslint-plugin-perfectionist to v5.14.0 ([#184](https://github.com/AntelopeJS/mongodb/pull/184))
- **deps:** Update dependency fast-check to v4.11.0 ([#185](https://github.com/AntelopeJS/mongodb/pull/185))
- **deps:** Update dependency @antelopejs/core to v1.24.9 ([#187](https://github.com/AntelopeJS/mongodb/pull/187))
- **deps:** Update dependency @antelopejs/core to v1.24.12 ([#191](https://github.com/AntelopeJS/mongodb/pull/191))
- **deps:** Update dependency @antelopejs/tooling-configs to v0.10.16 ([#188](https://github.com/AntelopeJS/mongodb/pull/188))
- **deps:** Update dependency @types/node to ^22.20.7 ([#193](https://github.com/AntelopeJS/mongodb/pull/193))
- **deps:** Update dependency @types/chai to v5 ([#195](https://github.com/AntelopeJS/mongodb/pull/195))
- **deps:** Update dependency mongodb-memory-server-core to v11 ([#196](https://github.com/AntelopeJS/mongodb/pull/196))
- **deps:** Update dependency @antelopejs/core to v1.25.3 ([#199](https://github.com/AntelopeJS/mongodb/pull/199))
- **deps:** Update antelopejs tooling configs ([#200](https://github.com/AntelopeJS/mongodb/pull/200))
- **deps:** Update antelopejs packages ([#205](https://github.com/AntelopeJS/mongodb/pull/205))
- Promote work/2026-12-06-fix-the-bugs-and-gaps-found-in-the-2026-93556d1c to main ([#207](https://github.com/AntelopeJS/mongodb/pull/207))

### ✅ Tests

- **schema-readiness:** Wait for the index build retry with a deadline that outlasts its backoff ([#197](https://github.com/AntelopeJS/mongodb/pull/197))

#### ⚠️ Breaking Changes

- **deps:** Require Node.js 20.19 for the mongodb driver 7 ([#202](https://github.com/AntelopeJS/mongodb/pull/202))

### ❤️ Contributors

- Antony Rizzitelli

## v1.8.15

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.14...v1.8.15)

### 🩹 Fixes

- Raise conflict-insert-race timeout and correct formal-skill TSDoc ([#178](https://github.com/AntelopeJS/mongodb/pull/178))

### 🏡 Chore

- **deps:** Update dependency @antelopejs/core to ~1.24.0 ([#180](https://github.com/AntelopeJS/mongodb/pull/180))

### ❤️ Contributors

- Antony Rizzitelli

## v1.8.14

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.13...v1.8.14)

### 🩹 Fixes

- **deps:** Depend on the stable @antelopejs/interface-database

### 💅 Refactors

- Switch the update stage on options.by ([#172](https://github.com/AntelopeJS/mongodb/pull/172))
- Use UpdatesByFunction from interface-database ([#175](https://github.com/AntelopeJS/mongodb/pull/175))

### 📖 Documentation

- Place the formal skill helper TSDoc on the declarations it documents ([#170](https://github.com/AntelopeJS/mongodb/pull/170))
- Describe each check.mjs declaration and fix three merged TSDoc blocks ([#171](https://github.com/AntelopeJS/mongodb/pull/171))

### 🏡 Chore

- Adopt tooling-configs 0.10 and satisfy the comment rule ([#169](https://github.com/AntelopeJS/mongodb/pull/169))
- **deps:** Update dependency oxlint-tsgolint to v7.0.2008 ([#174](https://github.com/AntelopeJS/mongodb/pull/174))
- **deps:** Update dependency randomstring to v1.3.2 ([#176](https://github.com/AntelopeJS/mongodb/pull/176))
- **deps:** Update dependency rimraf to v6.1.4 ([#177](https://github.com/AntelopeJS/mongodb/pull/177))

### 🤖 CI

- Stop forwarding the retired RELEASE_GITHUB_TOKEN ([#168](https://github.com/AntelopeJS/mongodb/pull/168))

### ❤️ Contributors

- Antony Rizzitelli

## v1.8.13

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.12...v1.8.13)

### 🩹 Fixes

- Load the database interfaces through require again ([#167](https://github.com/AntelopeJS/mongodb/pull/167))

### 🤖 CI

- Re-sync the AntelopeJS pack for the release app ([#166](https://github.com/AntelopeJS/mongodb/pull/166))

### ❤️ Contributors

- Antony Rizzitelli

## v1.8.12

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.11...v1.8.12)

### 🩹 Fixes

- **deps:** Depend on the stable @antelopejs/interface-database-catalog

### 📦 Build

- **ci:** Roll out trunk CI with merge queue ([#162](https://github.com/AntelopeJS/mongodb/pull/162))

### ✅ Tests

- Run the shared fewer-than-5 profile check ([#163](https://github.com/AntelopeJS/mongodb/pull/163))
- Give each orderBy array-key case its own timeout ([#164](https://github.com/AntelopeJS/mongodb/pull/164))

### ❤️ Contributors

- Antony Rizzitelli

## v1.8.11

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.10...v1.8.11)

### 🩹 Fixes

- **database:** Bind each function body's arguments in its own scope ([#158](https://github.com/AntelopeJS/mongodb/pull/158))
- **database:** Let a group mapper map to an object replace the row it maps ([#157](https://github.com/AntelopeJS/mongodb/pull/157))
- **database:** Resolve a group mapper's orderBy index on the grouped table ([#160](https://github.com/AntelopeJS/mongodb/pull/160))

### ✅ Tests

- **schema-readiness:** Await the resumed build instead of bounding it to 600ms ([#159](https://github.com/AntelopeJS/mongodb/pull/159))

### ❤️ Contributors

- Antony Rizzitelli

## v1.8.10

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.9...v1.8.10)

### 🩹 Fixes

- **database:** Answer false when match reads a non-text cell ([#149](https://github.com/AntelopeJS/mongodb/pull/149))
- **database:** Apply a group mapper's per-field stages to that field only ([#150](https://github.com/AntelopeJS/mongodb/pull/150))
- **database:** Rank an empty array first in an ascending group mapper orderBy ([#151](https://github.com/AntelopeJS/mongodb/pull/151))
- **database:** Rank a group mapper orderBy on an array key as $sort does ([#152](https://github.com/AntelopeJS/mongodb/pull/152))
- **database:** Let $sort rank the rows of a group mapper orderBy ([#153](https://github.com/AntelopeJS/mongodb/pull/153))
- **database:** Rank a lone group mapper orderBy before the group and slice as top-level ([#154](https://github.com/AntelopeJS/mongodb/pull/154))

### 📖 Documentation

- **changelog:** Name MongoDB 6.0 and the per-group mapper slice answer ([#155](https://github.com/AntelopeJS/mongodb/pull/155))

### ❤️ Contributors

- Antony Rizzitelli

## Unreleased

### Upgrade notes

- **Behavior change:** `match()` on a cell that holds no text answers `false` ([#149](https://github.com/AntelopeJS/mongodb/pull/149)). Before, a number, a boolean, an object, an array or a date in the matched column failed the whole query.
- **Behavior change:** each field of a `group` mapper reads only its own rows of the group ([#150](https://github.com/AntelopeJS/mongodb/pull/150)). Before, a `filter`, a `slice` or an `nth` in one field also filtered its sibling fields and the group keys, an `orderBy` in one field reordered the rows of its siblings, and the query answered wrong without an error. A `count(field)` in a mapper field now keeps the group key and the sibling fields, which it dropped before. An `nth` in a mapper field, or a mapper that is an `nth`, now answers the row or null, where it answered a one-element array, so `rows.nth(0).key("_id")` answers `"d"` instead of `["d"]`. A `map` to an object after a `filter` in a mapper field now answers the mapped object only.
- **Behavior change:** a `group` mapper field that cannot keep its stages to itself throws `Unsupported group mapper: <reason>` instead of answering wrong ([#150](https://github.com/AntelopeJS/mongodb/pull/150)). These shapes throw: a `filter` or a reduction after a `slice` or an `nth`; any stage but a row stage after a reduction, such as `distinct("f").count()` or `distinct("f").nth(0)`; and a `join`, `joinInner` or `union` in a mapper field. A join whose rows each had exactly one match answered right before and now throws.
- **Behavior change:** a nested `group` with a non-null key in a mapper field throws `Unsupported group mapper: a nested group with a non-null key`, where it threw `Nested sub-groups with non-null _id are not supported`.
- **Requirement:** a `group` mapper field that orders or slices its rows after the group runs them in a `$lookup` over `$documents`, which needs MongoDB 6.0 or later.
- **Behavior change:** a `slice` or an `nth` in a `group` mapper field over several groups answers per group ([#154](https://github.com/AntelopeJS/mongodb/pull/154)). v1.8.9 answered across the whole table: a mapper `slice(1, 3)` gave `[[r2, r3], [r4]]`, where it now gives `[[r4], [r3, r1]]`.
- A `group` mapper whose only field that answers rows has one `orderBy`, before any `slice` or `nth`, ranks the rows before the group again, as v1.8.9 did, so the group holds as many rows as in v1.8.9 ([#154](https://github.com/AntelopeJS/mongodb/pull/154)).
- A `slice` or an `nth` in a `group` mapper reads its arguments as a top-level `slice` or `nth` does, as in v1.8.9: a count past 32 bits answers every row, and a negative index throws MongoDB's `invalid argument to $skip stage`. A count computed per group, such as one read from the group key, still answers the rows it names ([#154](https://github.com/AntelopeJS/mongodb/pull/154)).
- An `orderBy` inside a `group` mapper still ranks the rows as a top-level `orderBy` and `find().sort()` do, arrays and dotted paths through arrays of subdocuments included ([#151](https://github.com/AntelopeJS/mongodb/pull/151), [#152](https://github.com/AntelopeJS/mongodb/pull/152), [#153](https://github.com/AntelopeJS/mongodb/pull/153)). These keep the v1.8.9 ranking under #150's per-field stages.

## v1.8.9

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.8...v1.8.9)

### 🩹 Fixes

- **catalog:** End a number range at values counted 5 times ([#148](https://github.com/AntelopeJS/mongodb/pull/148))
- **database:** Read a dotted top-level field name as one field in key() ([#147](https://github.com/AntelopeJS/mongodb/pull/147))

### ✅ Tests

- **verify:** Upkeep of the verify skill and two journeys ([#144](https://github.com/AntelopeJS/mongodb/pull/144))
- **formal:** Add targets for conflict inserts, cursor close and add/sub ([#145](https://github.com/AntelopeJS/mongodb/pull/145))

### ❤️ Contributors

- Antony Rizzitelli

## v1.8.8

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.7...v1.8.8)

### 🩹 Fixes

- **connection:** Tolerate a refused collMod after a lost collection create race ([#142](https://github.com/AntelopeJS/mongodb/pull/142))

### ❤️ Contributors

- Antony Rizzitelli

## v1.8.7

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.6...v1.8.7)

### 📦 Build

- Move to the next model with @antelopejs/tooling-configs 0.8 ([#140](https://github.com/AntelopeJS/mongodb/pull/140))

### ❤️ Contributors

- Antony Rizzitelli

## v1.8.6

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.5...v1.8.6)

### 🩹 Fixes

- **database:** Deliver inserts on the default instance's change feed ([#139](https://github.com/AntelopeJS/mongodb/pull/139))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.8.5

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.4...v1.8.5)

### 🩹 Fixes

- **catalog:** Fold rare category values in the aggregation pipeline ([#138](https://github.com/AntelopeJS/mongodb/pull/138))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.8.4

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.3...v1.8.4)

### 🚀 Enhancements

- **database:** Hand over cursor rows in batches ([#137](https://github.com/AntelopeJS/mongodb/pull/137))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.8.3

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.2...v1.8.3)

### 🚀 Enhancements

- **probe:** Export a connection probe that decides access with the catalog's rule ([#136](https://github.com/AntelopeJS/mongodb/pull/136))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.8.2

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.1...v1.8.2)

### 🩹 Fixes

- **database:** Retry a conflict insert that loses an _id race ([#135](https://github.com/AntelopeJS/mongodb/pull/135))

### ✅ Tests

- Give each mocha test and hook 10 s instead of 2 s ([#134](https://github.com/AntelopeJS/mongodb/pull/134))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.8.1

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.8.0...v1.8.1)

### 📖 Documentation

- **changelog:** Upgrade notes of mongodb 1.8.0 ([#130](https://github.com/AntelopeJS/mongodb/pull/130))

### 📦 Build

- **deps:** Cap the AntelopeJS ranges below the next minor ([#133](https://github.com/AntelopeJS/mongodb/pull/133))

### ✅ Tests

- **catalog:** Give the measure timeout test the time its reads take under load ([#132](https://github.com/AntelopeJS/mongodb/pull/132))

### 🤖 CI

- Run the checks on Windows beside Linux ([#131](https://github.com/AntelopeJS/mongodb/pull/131))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.8.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.7.0...v1.8.0)

### Upgrade notes

- Implements `@antelopejs/interface-database` `>=0.4.0 <0.5.0` ([#129](https://github.com/AntelopeJS/mongodb/pull/129)). An application on interface-database 0.3.x must upgrade to 0.4.0 with this release. In 0.4.0 a query is no longer thenable: run it with `.run()`. `await query` without `.run()` answers the query object and sends nothing to the server.
- **Behavior change:** with access control off on the server, the catalog's `RelationSummary.writes` now answers `insert`, `update` and `delete` as `true` for a collection, instead of `false` ([#127](https://github.com/AntelopeJS/mongodb/pull/127)). A view still answers `false` for all three.

### 🚀 Enhancements

- **deps:** Support @antelopejs/interface-database 0.4.0 ([#129](https://github.com/AntelopeJS/mongodb/pull/129))

### 🩹 Fixes

- **catalog:** Report every write allowed when access control is off ([#127](https://github.com/AntelopeJS/mongodb/pull/127))

### 💅 Refactors

- **database:** Fix the code behind every lint and SAFETY suppression ([#126](https://github.com/AntelopeJS/mongodb/pull/126))

### 📖 Documentation

- **readme:** Adopt the AntelopeJS framework README style ([#125](https://github.com/AntelopeJS/mongodb/pull/125))

### ✅ Tests

- Move the forbidden-input cases into untyped specs ([#128](https://github.com/AntelopeJS/mongodb/pull/128))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.7.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.6.4...v1.7.0)

### 🔥 Performance

- **connection:** Reuse one Db handle per client ([#124](https://github.com/AntelopeJS/mongodb/pull/124))

### 📦 Build

- **deps:** Bump @antelopejs/tooling-configs to 0.5.0 ([#122](https://github.com/AntelopeJS/mongodb/pull/122))
- **deps:** Bump @antelopejs/tooling-configs to 0.5.1 ([#123](https://github.com/AntelopeJS/mongodb/pull/123))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.6.4

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.6.3...v1.6.4)

### 🔥 Performance

- **connection:** Batch index creation and set up collections concurrently ([#113](https://github.com/AntelopeJS/mongodb/pull/113))
- **formal-check:** Explore scenarios on worker threads ([#114](https://github.com/AntelopeJS/mongodb/pull/114))

### 🩹 Fixes

- **expression:** Move a constant string receiver into a $let so add concatenates it ([#120](https://github.com/AntelopeJS/mongodb/pull/120))
- **database:** Read an update as a function only by the recorded func shape ([#117](https://github.com/AntelopeJS/mongodb/pull/117))
- **query:** Keep reading a mapped cursor past null values ([#118](https://github.com/AntelopeJS/mongodb/pull/118))
- **query:** Kill the server cursor of a cursor closed during its first aggregate ([#116](https://github.com/AntelopeJS/mongodb/pull/116))
- **expression:** Read add and sub operands on a date as seconds ([#119](https://github.com/AntelopeJS/mongodb/pull/119))

### 📦 Build

- **deps:** Bump @antelopejs/tooling-configs to 0.4.0 ([#121](https://github.com/AntelopeJS/mongodb/pull/121))

### ✅ Tests

- **verify:** Add the mongodb verify features ([#115](https://github.com/AntelopeJS/mongodb/pull/115))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.6.3

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.6.2...v1.6.3)

### 🩹 Fixes

- **deps:** Update ip-address and uuid to resolve runtime advisories ([#109](https://github.com/AntelopeJS/mongodb/pull/109))

### 📦 Build

- **deps:** Bump @antelopejs packages to the 2026-11-06 releases ([#111](https://github.com/AntelopeJS/mongodb/pull/111))

### 🏡 Chore

- **ci:** Remove the weekly mutation caller ([#108](https://github.com/AntelopeJS/mongodb/pull/108))

### ✅ Tests

- **formal:** Check queries against replacement index builds ([#107](https://github.com/AntelopeJS/mongodb/pull/107))

### 🤖 CI

- Call ci-node.yml@v1 ([#110](https://github.com/AntelopeJS/mongodb/pull/110))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.6.2

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.6.1...v1.6.2)

### 🏡 Chore

- Land the cleanup campaign on main ([#105](https://github.com/AntelopeJS/mongodb/pull/105))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.6.1

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.6.0...v1.6.1)

### 💅 Refactors

- Clear the residual ratchet findings ([#67](https://github.com/AntelopeJS/mongodb/pull/67))

### 📖 Documentation

- **readme:** Sync the compatibility table and list PostgreSQL ([#92](https://github.com/AntelopeJS/mongodb/pull/92))
- **readme:** Use one Discord invite ([#90](https://github.com/AntelopeJS/mongodb/pull/90))
- **github:** Send questions and ideas to Discord ([#96](https://github.com/AntelopeJS/mongodb/pull/96))
- **readme:** Link the package to AntelopeJS and AntelopeJS DMS ([cc4fac9](https://github.com/AntelopeJS/mongodb/commit/cc4fac9))

### 📦 Build

- **deps:** Bump @antelopejs/tooling-configs to 0.2.17 ([#69](https://github.com/AntelopeJS/mongodb/pull/69))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.6.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.5.1...v1.6.0)

### 🚀 Enhancements

- External mode and the database catalog ([#62](https://github.com/AntelopeJS/mongodb/pull/62))

### 💅 Refactors

- Clean the repo with the guardrail pack ([#66](https://github.com/AntelopeJS/mongodb/pull/66))

### 📦 Build

- **deps:** Adopt @antelopejs/interface-database 0.2.0 ([#65](https://github.com/AntelopeJS/mongodb/pull/65))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))
- Thomas ([@Thomasims](http://github.com/Thomasims))

## v1.5.1

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.5.0...v1.5.1)

### 🩹 Fixes

- **database:** Make queries on a schema wait for its index build ([#59](https://github.com/AntelopeJS/mongodb/pull/59))
- **database:** Start a replacement index build after the superseded one settles ([#61](https://github.com/AntelopeJS/mongodb/pull/61))

### 📖 Documentation

- **changelog:** Upgrade notes of mongodb 1.5.0 ([#56](https://github.com/AntelopeJS/mongodb/pull/56))

### 🏡 Chore

- Adopt the guardrail pack from tooling-configs 0.2.0 ([#57](https://github.com/AntelopeJS/mongodb/pull/57))
- Configure Renovate with the shared preset ([#58](https://github.com/AntelopeJS/mongodb/pull/58))

### ❤️ Contributors

- Antony Rizzitelli ([@Upd4ting](http://github.com/Upd4ting))

## v1.5.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.4.4...v1.5.0)

### Upgrade notes

- Implements `@antelopejs/interface-database` `>=0.1.11 <0.2.0` (unique indexes and `DuplicateKeyError`) ([#55](https://github.com/AntelopeJS/mongodb/pull/55)).
- `unique: true` makes the instance-led `<name>__i` index unique: a key is unique per instance. The unprefixed cross-instance companion is never unique.
- Index sync compares uniqueness: flipping the flag rebuilds the index.
- **Behavior change:** a write refused with code 11000 (insert, batch insert, update, replace, atomic mutation) now throws `DuplicateKeyError(index, fields)` with the declared index name (`_id` for the primary key) instead of the raw MongoDB error. Code that matched `code === 11000` must use `IsDuplicateKeyError(error)`.

### 🚀 Enhancements

- **database:** Unique indexes and DuplicateKeyError ([#55](https://github.com/AntelopeJS/mongodb/pull/55))

### ❤️ Contributors

- Antony Rizzitelli <rizzitelli.antony@pm.me>

## v1.4.4

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.4.3...v1.4.4)

### 🩹 Fixes

- **database:** Resolve subquery relations against the whole document ([#54](https://github.com/AntelopeJS/mongodb/pull/54))

### ❤️ Contributors

- Maxime Westhoven ([@mwesto](http://github.com/mwesto))

## v1.4.3

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.4.2...v1.4.3)

### 📖 Documentation

- Rewrite the README ([#51](https://github.com/AntelopeJS/mongodb/pull/51))
- **agents:** Simplify repository guidance ([#52](https://github.com/AntelopeJS/mongodb/pull/52))

### ❤️ Contributors

- Antony Rizzitelli <rizzitelli.antony@pm.me>

## v1.4.2

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.4.1...v1.4.2)

### 🩹 Fixes

- **database:** Keep $-prefixed string values literal ([#47](https://github.com/AntelopeJS/mongodb/pull/47))

### 📖 Documentation

- **readme:** Fix the outdated CLI commands ([#48](https://github.com/AntelopeJS/mongodb/pull/48))

### ❤️ Contributors

- Antony Rizzitelli <rizzitelli.antony@pm.me>

## v1.4.1

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.4.0...v1.4.1)

### 🩹 Fixes

- **schema:** Stop without waiting for the background schema initialization ([#45](https://github.com/AntelopeJS/mongodb/pull/45))

### ❤️ Contributors

- Antony Rizzitelli <rizzitelli.antony@pm.me>

## v1.4.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.3.1...v1.4.0)

### 🚀 Enhancements

- **indexes:** Lead secondary indexes with _instance and honor crossInstance ([#44](https://github.com/AntelopeJS/mongodb/pull/44))

### ❤️ Contributors

- Antony Rizzitelli <rizzitelli.antony@pm.me>

## v1.3.1

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.3.0...v1.3.1)

### 🩹 Fixes

- **connection:** Tolerate concurrent bookkeeping collection creation ([#41](https://github.com/AntelopeJS/mongodb/pull/41))
- **schema:** Keep registration and retry when schema initialization fails ([#42](https://github.com/AntelopeJS/mongodb/pull/42))

### 📖 Documentation

- **readme:** Remove social card image ([#37](https://github.com/AntelopeJS/mongodb/pull/37))

### 🏡 Chore

- Align community files with the organization defaults ([#36](https://github.com/AntelopeJS/mongodb/pull/36))
- Remove .git-blame-ignore-revs ([#38](https://github.com/AntelopeJS/mongodb/pull/38))

### 🤖 CI

- Use shared npm release workflow ([#35](https://github.com/AntelopeJS/mongodb/pull/35))
- **release:** Release next from a dedicated branch and restore requireCommits ([#39](https://github.com/AntelopeJS/mongodb/pull/39))
- **release:** Reference the shared release workflows through v1 ([#40](https://github.com/AntelopeJS/mongodb/pull/40))

### ❤️ Contributors

- Antony Rizzitelli <rizzitelli.antony@pm.me>

## v1.3.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.2.7...v1.3.0)

### 🚀 Enhancements

- **database:** Implement explicit atomic single-record mutations ([#33](https://github.com/AntelopeJS/mongodb/pull/33))

### 🏡 Chore

- Replace Biome with oxlint, oxfmt and Knip ([#32](https://github.com/AntelopeJS/mongodb/pull/32))

### 🤖 CI

- Standardize npm releases ([#31](https://github.com/AntelopeJS/mongodb/pull/31))

### ❤️ Contributors

- Antony Rizzitelli <rizzitelli.antony@pm.me>
- Thomas ([@Thomasims](http://github.com/Thomasims))

## v1.2.7

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.2.5...v1.2.7)

### 🩹 Fixes

- **schema:** Drain initialization before disconnect ([#30](https://github.com/AntelopeJS/mongodb/pull/30))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>

## v1.2.5

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.2.4...v1.2.5)

### 🩹 Fixes

- Support interface-core 0.0.11 ([#29](https://github.com/AntelopeJS/mongodb/pull/29))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>

## v1.2.4

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.2.3...v1.2.4)

### 🔥 Performance

- Parallelize per-table deletes in DestroyInstance ([#25](https://github.com/AntelopeJS/mongodb/pull/25))
- Evict openQueries entry and close server cursor when a read fails ([#26](https://github.com/AntelopeJS/mongodb/pull/26))
- Emit index-eligible $in match for getAll with literal value arrays ([#27](https://github.com/AntelopeJS/mongodb/pull/27))

### ❤️ Contributors

- Fabrice Cst <fabrice@altab.be>

## v1.2.3

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.2.2...v1.2.3)

## v1.2.2

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.2.1...v1.2.2)

### 🩹 Fixes

- **connection:** Handle race on collection creation ([74182eb](https://github.com/AntelopeJS/mongodb/commit/74182eb))

### 🎨 Styles

- Apply biome formatting ([2204372](https://github.com/AntelopeJS/mongodb/commit/2204372))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>

## v1.2.1

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.1.0...v1.2.1)

### 🚀 Enhancements

- **database:** Single physical DB with prefixed collections, explicit instance lifecycle ([#20](https://github.com/AntelopeJS/mongodb/pull/20))

### 🎨 Styles

- Apply biome formatting ([bbdb6e2](https://github.com/AntelopeJS/mongodb/commit/bbdb6e2))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>
- Thomas ([@Thomasims](http://github.com/Thomasims))

## v1.2.0

### ⚠ Breaking Changes (pre-adoption — minor bump)

- **database:** Single physical MongoDB database for all schemas — configured via the new required `database` option in module config. Collections are now named `<schemaId>__<tableName>`. Cross-schema `$lookup` and `$unionWith` are now native (no more `Cross-physical-store subquery not supported` error).
- **database:** Removed `SchemaOptions.physicalStore` and `TableDefinition.tenantScoped` (interface-side revert). Removed `assertSamePhysicalStore` guard.
- **database:** Per-document instance marker renamed from `tenant_id` to `_instance`. Default (unnamed) instance stores `_instance: null`; named instances store the string id.
- **database:** `CROSS_TENANT` symbol renamed to `CROSS_INSTANCE` (interface-side); `TenantId` → `InstanceId`.
- **database:** Re-introduced explicit instance lifecycle. `createInstance` / `destroyInstance` / `listInstances` are now backed by an adapter-owned `__antelope_instances` collection.

### Migration

Existing on-disk data is not readable post-upgrade: the database name, collection names, and per-document instance field have all changed. Operators must run a one-off migration with `mongodump` / `mongorestore` (or a shell script) to:

1. Move collections from `<schemaId>` DBs into the new single configured database.
2. Rename collections from `<tableName>` to `<schemaId>__<tableName>`.
3. Rename the `tenant_id` field on every document to `_instance` (or, if no tenant existed, stamp `_instance: null`).
4. Optionally seed `__antelope_instances` from the distinct `_instance` values per schema.

## v1.1.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.0.8...v1.1.0)

### 🚀 Enhancements

- **database:** Adopt interface-database 0.1.0 with physical store and tenant scoping ([#19](https://github.com/AntelopeJS/mongodb/pull/19))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>

## v1.0.8

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.0.7...v1.0.8)

### 🩹 Fixes

- **database:** Preserve literal dotted keys in update() ([#18](https://github.com/AntelopeJS/mongodb/pull/18))

### ❤️ Contributors

- Thomas ([@Thomasims](http://github.com/Thomasims))

## v1.0.7

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.0.6...v1.0.7)

### 🩹 Fixes

- Incorrect use of $in in getAll ([cfca4ed](https://github.com/AntelopeJS/mongodb/commit/cfca4ed))
- **database:** Detect compound index field order changes on init ([#17](https://github.com/AntelopeJS/mongodb/pull/17))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>
- Thomasims <thomas@antelopejs.com>

## v1.0.6

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.0.5...v1.0.6)

### 🩹 Fixes

- **database:** Implement missing expression operators ([#15](https://github.com/AntelopeJS/mongodb/pull/15))
- **database:** Resolve TODOs across query pipeline ([#16](https://github.com/AntelopeJS/mongodb/pull/16))
- **database:** Wrap constant objects in $literal for dynamic $getField support ([20de761](https://github.com/AntelopeJS/mongodb/commit/20de761))

### 🏡 Chore

- Format package.json and bump interface-database to ^0.0.3 ([f8e937b](https://github.com/AntelopeJS/mongodb/commit/f8e937b))

### 🎨 Styles

- Format package.json and test config ([d6b18fe](https://github.com/AntelopeJS/mongodb/commit/d6b18fe))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>
- Thomas ([@Thomasims](http://github.com/Thomasims))

## v1.0.5

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.0.4...v1.0.5)

### 🩹 Fixes

- **database:** Handle subqueries inside $map expressions ([5712c55](https://github.com/AntelopeJS/mongodb/commit/5712c55))
- **database:** Handle subqueries inside $map expressions" ([c292236](https://github.com/AntelopeJS/mongodb/commit/c292236))
- **database:** Handle subqueries inside $map expressions with optimized $in lookup ([adfafb0](https://github.com/AntelopeJS/mongodb/commit/adfafb0))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>

## v1.0.4

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.0.3...v1.0.4)

### 🩹 Fixes

- **database:** Support cross-database lookups via post-processing ([f7e3120](https://github.com/AntelopeJS/mongodb/commit/f7e3120))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>

## v1.0.3

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.0.2...v1.0.3)

### 🩹 Fixes

- **database:** Support cross-database $lookup for join and lookup stages ([695363f](https://github.com/AntelopeJS/mongodb/commit/695363f))
- **database:** Prevent $unwind after distinct in group callback context ([76f54c1](https://github.com/AntelopeJS/mongodb/commit/76f54c1))

### 🎨 Styles

- Apply linter formatting ([bb3af9b](https://github.com/AntelopeJS/mongodb/commit/bb3af9b))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>

## v1.0.2

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.0.1...v1.0.2)

### 🩹 Fixes

- **database:** Return null for unresolved single-element subqueries ([881de10](https://github.com/AntelopeJS/mongodb/commit/881de10))
- **database:** Allow join/lookup/union in arg-based pipeline contexts ([1ffb969](https://github.com/AntelopeJS/mongodb/commit/1ffb969))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>

## v1.0.1

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v1.0.0...v1.0.1)

### 🩹 Fixes

- **database:** Decode args in stage_get/stage_getAll for subquery context ([d18b3a4](https://github.com/AntelopeJS/mongodb/commit/d18b3a4))
- **database:** Clean up temporary $lookup fields from subquery results ([b82f0fb](https://github.com/AntelopeJS/mongodb/commit/b82f0fb))

### 🏡 Chore

- Update package.json and remove unused test file ([46424f7](https://github.com/AntelopeJS/mongodb/commit/46424f7))
- Update dependencies ([816127a](https://github.com/AntelopeJS/mongodb/commit/816127a))

### 🎨 Styles

- Apply linter formatting ([6a38b42](https://github.com/AntelopeJS/mongodb/commit/6a38b42))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>

## v1.0.0

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v0.1.1...v1.0.0)

### 🚀 Enhancements

- Aql2 implementation and tests ([#12](https://github.com/AntelopeJS/mongodb/pull/12))
- AQL2 implementation with row-level operations and schema improvements ([#13](https://github.com/AntelopeJS/mongodb/pull/13))
- Better group typing ([bfed8f1](https://github.com/AntelopeJS/mongodb/commit/bfed8f1))
- Support function-based .update() for expression-based field updates ([8dad4ff](https://github.com/AntelopeJS/mongodb/commit/8dad4ff))
- Add multi-key .getAll() tests and fix $in query ([9451e43](https://github.com/AntelopeJS/mongodb/commit/9451e43))
- Add boolean to .getAll() key types ([40bcc90](https://github.com/AntelopeJS/mongodb/commit/40bcc90))
- Add union operation for streams ([e1ec7f2](https://github.com/AntelopeJS/mongodb/commit/e1ec7f2))
- Use Selection in lookup instead of Table ([3000cc4](https://github.com/AntelopeJS/mongodb/commit/3000cc4))
- **database:** Add conflict resolution options to insert ([bf22440](https://github.com/AntelopeJS/mongodb/commit/bf22440))

### 🩹 Fixes

- Handles literal values in aggregation expressions ([7de7e95](https://github.com/AntelopeJS/mongodb/commit/7de7e95))
- Datum.lookup ([65dcd5e](https://github.com/AntelopeJS/mongodb/commit/65dcd5e))
- ValueProxy.constant ([3e94913](https://github.com/AntelopeJS/mongodb/commit/3e94913))
- Relax update typing ([df38464](https://github.com/AntelopeJS/mongodb/commit/df38464))
- SingleSelection.update ([386a3ef](https://github.com/AntelopeJS/mongodb/commit/386a3ef))
- Union with different wrappedObjects ([c35873e](https://github.com/AntelopeJS/mongodb/commit/c35873e))
- **database:** Preserve existing instances on schema re-registration ([acea183](https://github.com/AntelopeJS/mongodb/commit/acea183))
- Remove incorrect timezone parameter ([3e660e9](https://github.com/AntelopeJS/mongodb/commit/3e660e9))
- **database:** Return epoch in seconds and add date operation tests ([1aee99b](https://github.com/AntelopeJS/mongodb/commit/1aee99b))
- Resolve biome lint warnings ([#14](https://github.com/AntelopeJS/mongodb/pull/14))
- **database:** Use $replaceWith for aggregation expressions in update ([c195d87](https://github.com/AntelopeJS/mongodb/commit/c195d87))

### 💅 Refactors

- Split boolean-option methods into dedicated variants ([afc5af9](https://github.com/AntelopeJS/mongodb/commit/afc5af9))
- **database:** Require explicit instance creation ([e07e46b](https://github.com/AntelopeJS/mongodb/commit/e07e46b))

### 📖 Documentation

- Improved shields ([#5](https://github.com/AntelopeJS/mongodb/pull/5))

### 📦 Build

- Replace rm -rf with rimraf ([#10](https://github.com/AntelopeJS/mongodb/pull/10))

### 🏡 Chore

- Remove ci publish adopt guidelines strict ts interface tests ([#11](https://github.com/AntelopeJS/mongodb/pull/11))
- Simplify CI workflow triggers, update AGENTS.md, and add @internal tag ([c1d0dfc](https://github.com/AntelopeJS/mongodb/commit/c1d0dfc))
- Update exports ([74f258e](https://github.com/AntelopeJS/mongodb/commit/74f258e))
- Lint & update exports ([494c6bc](https://github.com/AntelopeJS/mongodb/commit/494c6bc))
- Migrate from local beta interfaces to published @antelopejs packages ([d626a5c](https://github.com/AntelopeJS/mongodb/commit/d626a5c))

### ✅ Tests

- Add getAll().orderBy() chaining test ([82de8b1](https://github.com/AntelopeJS/mongodb/commit/82de8b1))
- **database:** Update tests for explicit instance lifecycle ([164df84](https://github.com/AntelopeJS/mongodb/commit/164df84))
- **database:** Add do operation sub-query get test ([e4e02c7](https://github.com/AntelopeJS/mongodb/commit/e4e02c7))
- **database:** Add do operation sub-query get test" ([7700f8c](https://github.com/AntelopeJS/mongodb/commit/7700f8c))

### 🤖 CI

- Remove test:coverage step from CI workflow ([cda2ba9](https://github.com/AntelopeJS/mongodb/commit/cda2ba9))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>
- Thomasims <thomas@antelopejs.com>
- Glastis ([@Glastis](http://github.com/Glastis))

## v0.1.1

[compare changes](https://github.com/AntelopeJS/mongodb/compare/v0.1.0...v0.1.1)

### 🚀 Enhancements

- Changelog generation is now using changelogen ([#8](https://github.com/AntelopeJS/mongodb/pull/8))
- Lookup ([3a261d6](https://github.com/AntelopeJS/mongodb/commit/3a261d6))

### 🩹 Fixes

- ImplementInterface no longer throw an error ([#6](https://github.com/AntelopeJS/mongodb/pull/6))
- Filter with object ([c5e8587](https://github.com/AntelopeJS/mongodb/commit/c5e8587))
- Single index names ([0279b19](https://github.com/AntelopeJS/mongodb/commit/0279b19))
- ListDatabases() ([13e92a5](https://github.com/AntelopeJS/mongodb/commit/13e92a5))
- Linting ([b61eb8a](https://github.com/AntelopeJS/mongodb/commit/b61eb8a))
- Revert index names ([a7337df](https://github.com/AntelopeJS/mongodb/commit/a7337df))
- Linting ([b688fe9](https://github.com/AntelopeJS/mongodb/commit/b688fe9))
- Linting ([6de9027](https://github.com/AntelopeJS/mongodb/commit/6de9027))
- Dont remove all fields in lookup ([99c6dc3](https://github.com/AntelopeJS/mongodb/commit/99c6dc3))

### 📦 Build

- Update prepare command ([7680f84](https://github.com/AntelopeJS/mongodb/commit/7680f84))
- Command 'build' that remove previous one before building ([#7](https://github.com/AntelopeJS/mongodb/pull/7))
- Update changelog config ([4c9da26](https://github.com/AntelopeJS/mongodb/commit/4c9da26))

### 🏡 Chore

- Update tsconfig.json paths ([ca9b86c](https://github.com/AntelopeJS/mongodb/commit/ca9b86c))
- Lint ([19d6c5d](https://github.com/AntelopeJS/mongodb/commit/19d6c5d))

### 🤖 CI

- Add GitHub Workflow to validate interface export ([#9](https://github.com/AntelopeJS/mongodb/pull/9))

### ❤️ Contributors

- Antony Rizzitelli <upd4ting@gmail.com>
- Thomas ([@Thomasims](http://github.com/Thomasims))
- Thomasims <thomas@antelopejs.com>
- Fabrice Cst <fabrice@altab.be>
- Glastis ([@Glastis](http://github.com/Glastis))

## [0.1.0](https://github.com/AntelopeJS/mongodb/compare/v0.0.1...v0.1.0) (2025-05-29)

### Features

- default config ([#4](https://github.com/AntelopeJS/mongodb/issues/4)) ([65b7174](https://github.com/AntelopeJS/mongodb/commit/65b7174ae0a091a9b7d496a49bbf45a7df9654f5))

## 0.0.1 (2025-05-08)
