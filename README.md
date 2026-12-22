# pg

A pure Baf PostgreSQL driver (`github.com/twharmon/pg`) targeting modern PostgreSQL servers over TCP and TLS 1.3.

## Features

- Extended query protocol (`Parse` / `Bind` / `Describe` / `Execute` / `Sync`)
- `SCRAM-SHA-256`, `SCRAM-SHA-256-PLUS` (RFC 5929 `tls-server-end-point` channel binding), cleartext, and trust authentication
- SSL modes: `.prefer`, `.disable`, `.allow`, `.require`, `.verify_ca`, `.verify_full`
- Concurrency-safe connection pool with `std/task` cancellation and out-of-band `CancelRequest`
- Transactions (`begin`, `begin_options`, `with_tx`, `with_tx_options`) and prepared statements (`Conn.prepare`)
- Push iterators (`rows.all()`, `rows.all_values()` via `std/iter`) that drain and release pooled connections automatically on loop exit or `break`
- `rows.scan`, dynamic `Value` with accessor methods (`as_i64`, `as_str`, etc.), inline `Nullable<T>`, `JSON<T>`, and custom `Encoder`/`Decoder`
- Structured `*pg.Error` inspection (SQLSTATE, constraint, detail, hint) via `errors.as`

## Usage

```baf
import (
	"fmt"
	pg "github.com/twharmon/pg"
	"task"
	"time"
)

fn list_users(pool *pg.Pool) error {
	rows := try pool.query("SELECT user_id, name, bio FROM users ORDER BY user_id")
	for row := range rows.all() {
		var id i64
		var name str
		var bio pg.Nullable<str>
		try row.scan(&id, &name, &bio)
		fmt.printf("%d: %s (%s)\n", id, name, bio.unwrap_or("none"))
	}
	return rows.err()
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

`Nullable<T>` defaults to `.null`. Use `pg.Nullable<str>.value("hello")` to bind a present value or `pg.Nullable<str>.null` to bind SQL NULL. Read the value with `get()`, `unwrap_or(fallback)`, or check for SQL NULL with `is_null()`.

## Notes

- Baf's `net/tls` supports TLS 1.3 only.
- MD5 password authentication and Unix domain sockets are intentionally not supported.
- Config-only API (`pg.connect`, `pg.open_pool`).
- Higher-level struct mapping, `@Table`/`@Column` attributes, and typed query helpers are intentionally left to an ORM layer built on top of `pg`.
