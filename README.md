# Kurbisio 

Kurbisio is a golang framework for developing backends. Core features are:

- declarative infrastructure (in JSON)
- auto generation of interfaces and relational database models
- row-level based access control with different roles
- full type safety (with JSON schema)
- timer events and job processing
- abstracts underlying core AWS services (such as RDS and S3)

## Error responses

By default Kurbisio answers errors in plain text, like `http.Error`, and a stale revision with
the stored resource as the `409` body. To answer with RFC 9457 problem documents
(`application/problem+json`) instead, install the error writer from `core/problem` before any
other middleware:

```go
problems := problem.Writer{TypePrefix: "urn:example:problem:", Realm: "example"}
router.Use(core.WithErrorWriter(problems.KurbisioError))
```

With it, a caller who is authenticated but lacks permission gets `403` rather than `401`, and a
stale revision is a `revision_conflict` problem with the stored resource in `current`, which the
Kurbisio client still returns as the result. Use `problems.Write` or `problems.Error` in your own
handlers so that their errors look the same.


## History

Kurbisio was initially developed 2021 by Dalarub & Ettrich GmbH, a consultancy company founded
by Daniel Alarcon-Rubio and Matthias Ettrich. It was used for internal projects, including a
running and fitness app which later became twaiv.

Contributors:
Daniel Alarcon-Rubio
Matthias Ettrich
Gregory Lenoble
Dima Shelamov

## Unit Tests

You need a postgres database and a localstack instance for running :
```
docker run --rm --name some-postgres -p 5432:5432 -e POSTGRES_PASSWORD=docker -d postgres
docker compose -f docker/docker-compose.localstack.yml up -d
```

Then use standard go commands, like

```
export POSTGRES_HOST=localhost
export POSTGRES_PORT=5432
export POSTGRES_USER=postgres
export POSTGRES_DB=postgres
export POSTGRES_PASSWORD=docker
go test ./... -count 1
```

**Note:** Kurbisio uses **pgx v5** as the PostgreSQL driver. Connection strings should follow the pgx format:
- New format: `postgresql://user:password@host:port/database?sslmode=disable`
- Legacy libpq format `host=localhost port=5432 user=postgres dbname=postgres sslmode=disable password=yourpass`

### Database Connection Configuration

The default connection pool configuration is:
- Max Connections: 5
- Min Connections: 0
- Max Connection Lifetime: 15 minutes
- Max Connection Idle Time: 5 minutes

You can customize these settings using `csql.OpenWithSchemaAndConfig()` with a custom `csql.PoolConfig`.

The -count 1 parameter disables test result caching. If you also specify -v you will see t.Log(...) output also for the 
passing unit tests. This can be handy for test-fist development.
