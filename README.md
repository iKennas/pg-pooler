# pg-pooler

A **PgBouncer-lite** connection pooler for PostgreSQL written in Go. Multiplexes many client connections over a small set of backend TCP links, with **session** and **transaction** pooling modes.

Built to understand the PostgreSQL wire protocol and connection multiplexing without deploying full PgBouncer.

## Run

```bash
go build -o pg-pooler ./cmd/pg-pooler
./pg-pooler -listen :6432 -backend localhost:5432 -max 8 -mode transaction
```

Point your app at `:6432` instead of `:5432`.

## Pool modes

| Mode | Behavior |
|------|----------|
| `transaction` | Backend connection returned to the pool after each transaction (`Sync` boundary) |
| `session` | One backend connection held for the entire client session |

## Layout

```
cmd/pg-pooler/          CLI entrypoint
internal/protocol/      Wire message framing + startup packets
internal/pool/          Connection pool (acquire / release)
internal/proxy/           Client ↔ backend relay
```

## Tests

Mock backend servers exercise startup handshake, simple queries, and pool reuse:

```bash
go test ./...
```

## License

MIT — see [LICENSE](LICENSE).
