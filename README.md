# pg

A pure Baf PostgreSQL driver (`github.com/twharmon/pg`) targeting modern PostgreSQL servers over TCP and TLS 1.3.

## Features

- Extended query protocol (`Parse` / `Bind` / `Describe` / `Execute` / `Sync`)
- `SCRAM-SHA-256`, `SCRAM-SHA-256-PLUS` (RFC 5929 `tls-server-end-point` channel binding), cleartext, and trust authentication
- SSL modes: `.prefer`, `.disable`, `.allow`, `.require`, `.verify_ca`, `.verify_full`
- Concurrency-safe connection pool with `std/task` cancellation and out-of-band `CancelRequest`
- Transactions (`begin`, `begin_options`, `with_tx`, `with_tx_options`) and prepared statements (`Conn.prepare`)
- Generic `query<T>()` with compile-time struct decoding and fallible streaming iterators
- Raw queries with `query_raw()`, `rows.all()`, and `rows.all_values()` that drain and release pooled connections automatically
- Generic sequential `rows.scan<T>()`, dynamic `Value` with accessor methods (`as_i64`, `as_str`, etc.), inline `Nullable<T>`, `JSON<T>`, and custom `Encoder`/`Decoder`
- Structured `*pg.Error` inspection (SQLSTATE, constraint, detail, hint) via `errors.as`

## Usage

```baf
import (
	"fmt"
	pg "github.com/twharmon/pg"
	"task"
	"time"
)

type User struct {
	@pg.column("user_id")
	pub id   i64
	pub name str
	pub bio  pg.Nullable<str>
}

fn list_users(pool *pg.Pool) error {
	try for user := range pool.query<User>("SELECT user_id, name, bio FROM users ORDER BY user_id") {
		fmt.printf("%d: %s (%s)\n", user.id, user.name, user.bio.get() or "none")
	}
	return nil
}

fn main() error {
	pool := try pg.open_pool({
		host: "localhost",
		port: 5432,
		database: "mydb",
		user: "app",
		password: "secret",
		ssl_mode: .require,
		max_conns: 16,
	})
	defer pool.close()

	return task.with_timeout(time.seconds(5), (s task.Scope) error => {
		tag := try pool.exec(
			"INSERT INTO users (name, email) VALUES ($1, $2)",
			"alice",
			"alice@example.com",
		)
		fmt.printf("inserted %d row(s)\n", tag.rows_affected)
		return list_users(pool)
	})
}
```

`Nullable<T>` defaults to `.null`. Use `pg.Nullable<str>.value("hello")` to bind a present value or `pg.Nullable<str>.null` to bind SQL NULL. Read the value with `get()`, provide a fallback with `user.bio.get() or "none"`, or check for SQL NULL with `is_null()`.

Typed queries match public struct fields to returned column names regardless of column order. Use `@pg.column("...")` to override the name or `@pg.skip()` to skip a field. Missing or ambiguous mapped columns return an error. Extra result columns are ignored.

`query<T>()` is available on connections, pools, transactions, and prepared statements. It executes when iteration begins, and `try for` propagates query, decoding, and cleanup errors, including after an early `break`.

## Sequential scanning

Use `query_raw()` when reading individual columns. Each `scan<T>()` consumes the next column in result order. The column cursor resets for each new row.

```baf
fn list_users_raw(pool *pg.Pool) error {
	rows := try pool.query_raw("SELECT user_id, name, bio FROM users ORDER BY user_id")
	try for row := range rows.all() {
		id := try row.scan<i64>()
		name := try row.scan<str>()
		bio := try row.scan<pg.Nullable<str>>()
		fmt.printf("%d: %s (%s)\n", id, name, bio.get() or "none")
	}
	return nil
}
```

## Notes

- Baf's `net/tls` supports TLS 1.3 only.
- MD5 password authentication and Unix domain sockets are intentionally not supported.
- Config-only API (`pg.connect`, `pg.open_pool`).
- With a Baf release that has `task.contain` (after 0.0.8), a contained panic does not leak pooled connections: `with_tx` rolls back, and typed queries and row iterators close their result set. After `query_raw()`, `begin()` or `prepare()`, use `defer` to clean up.
- Requires Baf 0.0.8 or later.
