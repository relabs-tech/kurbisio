# kurbisio

Schema-first backend framework in Go on top of Postgres. A JSON configuration declares collections, singletons, blobs and
relations, and kurbisio creates the tables, the REST API, access control and a job queue. `core/backend/doc.go` is the
reference for the configuration and the REST API. This file has what is not in there: how things work inside, pitfalls,
and what we would change.

kurbisio runs in production and is maintained, but not developed much further. Prefer small, behaviour-preserving changes.

| Path | What |
| --- | --- |
| `core/backend/` | Tables, routes, interceptors, notifications, jobs. `collection.go` and `relation.go` are the largest files |
| `core/client/` | Go client for the REST API, in-process or over HTTP |
| `core/schema/` | Validation with JSON schema |
| `core/access/` | Authorization, JWT |
| `core/csql/`, `core/registry/` | Database access, persistent key-value store |

Tests need Postgres, see `README.md`. CI also runs staticcheck.

## How it works

**Tables.** Every resource has a table with its identifiers, `timestamp`, `revision`, indexed columns for static and
searchable properties and the external index, and one `properties` column of type `json` with everything else.

**Table updates.** Tables are only created or changed if the hash of the configuration (or `InternalDatabaseSchemaVersion`)
differs from the last start, or if `UpdateSchema` is set. `DidUpdateSchema()` tells the application about it, which can use
it for its own SQL. To get such code executed again, the configuration has to change.

**Client.** `client.NewWithRouter` calls the handlers in the same process, without a network, but with all JSON encoding,
routing and authorization.

- All methods return the HTTP status and an error. 404 is an error too, so check the status if an item may be missing.
- After 204 the result is not touched. An empty singleton leaves the zero value.
- `List` returns at most 100 items without telling that there are more. Use `FirstPage()`, `HasData()` and `Next()`.
- The order is newest first, by `timestamp`, which the writer can set. Pass `order=asc` to turn it around.
- `WithFilter` works with any property, but without an index if it is only in the JSON. `WithSearch` needs a searchable
  property or an index and uses a `LIKE` pattern.
- `Upsert` replaces the whole object: a property which is missing in the new object is gone. `Patch` merges.
- Send the `revision` you have read if a concurrent change must not be overwritten. A conflict returns 409 and the current
  object as the result. A negative or no revision overwrites, zero only creates.

**Custom behaviour**

- `HandleResourceRequest` runs within the request, can change the data and can refuse the operation.
- `HandleResourceNotification` runs later as a job, after the change was committed. The job is saved in the transaction of
  the change, so it does not get lost.
- Both miss some operations: property updates cannot be intercepted, and clearing a collection sends one notification for
  all items.

**Jobs** (`core/backend/jobs.go`) are events and notifications in the tables `_job_` and its background variant.

- `RaiseEvent` and `ScheduleEvent` merge events with the same type, key, resource and resource ID as long as they are
  pending: the latest payload wins. `QueueEvent` never merges. Notifications are merged as well, so a handler sees the
  latest state and not every change.
- An error or panic in a handler leads to a retry, with increasing delays. A job runs up to **four** times, although the
  comment of `ProcessJobsSyncWithTimeouts` says three. Then it stays in the table as failed until `HealthPurge`.
- A job can run twice. Handlers have to tolerate it.
- `RaiseEvent` is **not** part of any transaction of the caller. Data can be saved without its event, or the other way
  round. Use a notification if both belong together.
- `RaiseEvent` fails if no handler is installed for the type.
- It works on AWS Lambda, because `ProcessJobsSync` processes the pending jobs and returns. Queues which need a permanent
  worker do not fit there.

## Pitfalls we ran into

- **No transaction over several calls.** Each client call commits on its own. Deleting items and creating their
  replacements can stop halfway. Order the calls so that a repetition repairs it, or do it in a job which is retried.
- **Paths and parameters are strings.** `Collection("user/devcie")` compiles. Keep them in a few helper functions.
- **IDs should not carry information.** IDs calculated from content prevent duplicates, which is useful for "one per user
  and year". If they are used as a lock between devices, everybody needs the current counter. Check the state instead.
- **Loading too much is easy.** There are no projections or aggregations. If you need a few numbers from many objects,
  use SQL on the tables. The same goes for spatial or fuzzy text search, which can live in additional indexes.
- **A schema is a contract with old clients.** Mobile apps stay installed for years. Never add a required property without a
  default in the configuration, and never remove a required one from responses while old apps still read it.

## Separate the public API from the stored models

By default the schema of a collection is both: how the data is stored, and what clients see. This is convenient, but then
every internal change can break an installed app, and internal properties are visible to everybody who may read the item.

Another user of kurbisio describes the public API with OpenAPI models instead, separate from the kurbisio schemas. We
recommend this:

- The stored model can change and have more properties than the public one. Nothing gets public by accident.
- Tools can protect the contract, for example `oasdiff` in CI, which reports changes that break existing clients.
- The price is a second model and code to convert between them. Test the conversion, a forgotten property is easy to miss.

For an existing application, do not convert everything. Use separate models for new endpoints, do not permit clients to
read collections with internal data, and check in CI that schemas used by clients only change in a compatible way.

## Model generation with quicktype

The schemas are also the source for Go and Dart models. That does not happen in this repository: the application calls a
fork of quicktype, `relabs-tech/quicktype`, branch `relabs`, in a Docker container, once for each schema and language.
The fork is based on quicktype from August 2020. Our patches are in `Golang.ts` and `Dart.ts`: `uuid` and `date-time` in
Go, null safety, top-level classes implement `Model`, and shared code moved to `interface.dart`.

### What is wrong

1. **Shared types are duplicated in Dart.** Every schema becomes one file with all types it refers to. If ten schemas refer
   to `refs/location.json`, there are ten classes `Location`. They are different types for Dart, so values cannot be passed
   from one model to another, and importing two models leads to name conflicts. Go does not have this problem, because each
   type gets a file of its own in one package, but there a second type with the same name would silently replace the first.
2. **Missing objects crash the Dart app.** Lists, maps and optional objects are checked for null. A *required* object is not:
   `location: Location.fromJson(json["location"])`. If the backend stops sending it, parsing the whole response fails.
   So a required object can never be removed as long as an old app is in use.
3. **Unknown enum values** become null in Dart, without any notice.
4. **The models are fixed by hand.** Because of the first two, the app has its own copies with imports instead of duplicates.
   They have to be merged after every change of a schema, and nothing checks that they still match.
5. **The fork is stuck.** It is years behind upstream and pinned to old versions of Node and TypeScript.

### What we would change

The schemas are fine, the generator is the problem. quicktype is made to guess types from JSON examples. We only need the
small part of JSON schema that we use: objects, arrays, maps, enums, `$ref`, `date-time` and `uuid`.
With a separate public API, the Dart generator only has to cover the public models.

Write a small generator of our own, preferably in Go, so that no Docker or Node is needed:

- Read all schemas at once. Each file in `refs/` becomes exactly one type in one file, and other models import it.
- Report an error if two different types have the same name.
- **Dart reads tolerantly:** everything is nullable, a missing or invalid value never throws, unknown properties are ignored,
  and unknown enum values are reported. `required` is for validation in the backend, not for the app.
- **Dart writes strictly:** null values are left out, like today.
- Keep the names of the current classes, properties and enum values, so that the app only has to change its imports.
- The output is deterministic and never edited. The build fails if it does not match the schemas.
- Test it with real responses, including those of older backends: parse and write them, and compare.

Do it step by step: first Dart, where the trouble is, and compare Go with the current output before switching.

Before that, two cheaper options are worth a try, neither of which we have tested: giving quicktype all schemas in one call,
so that it can share the types, and the current upstream version, which may support null safety without our patches.

## Would we use kurbisio again?

For existing applications: yes, replacing it costs a lot and users would not notice. For a new project we would keep the
idea of one source of truth, but use common tools: SQL migrations, `sqlc` for typed queries, and OpenAPI for the clients. They
have transactions, more is checked by the compiler, and people as well as AI already know them. For jobs, look at River
first, unless everything has to run on Lambda.

If one part is worth extracting, it is the job queue. It should then accept the transaction of the caller and know nothing
about collections.
