# vertx-jdbc-client 5.x: silent write loss after any transaction

Minimal reproducer for a data-integrity bug in **vertx-jdbc-client 5.x** (confirmed on 5.1.3):
after **any** `Pool.withTransaction(...)` — including a fully successful one — the underlying
pooled `java.sql.Connection` is left with `autocommit=false` **forever**. Every subsequent
non-transactional query on that connection then runs in a silent implicit transaction that is
never committed: the query reports success, but its writes are invisible and are permanently
destroyed by any unrelated later ROLLBACK on the same pooled connection.

## Why

- `io.vertx.jdbcclient.impl.actions.JDBCTxOp.execute()` ends COMMIT/ROLLBACK with
  `finally { conn.setAutoCommit(false); }` and `setAutoCommit(true)` is never called anywhere.
- Bare queries are never explicitly committed by the driver (`JDBCTxOp` is the only place
  `commit()` appears), so their durability depends entirely on `autocommit=true`.
- The 5.x sql-client pool holds raw JDBC connections and recycles leases via
  `Connection.endRequest()` — a JDBC 4.3 *hint* with a default no-op implementation — so nothing
  ever resets the flag. (On 4.x the same line was masked: every operation was a full
  `DataSource` checkout/checkin, and pools like HikariCP reset autocommit on checkin.)

## Requirements

- JDK 17+, Maven, Docker (for MySQL)

## Run

```bash
docker compose up -d --wait
mvn -q compile exec:java
```

Expected output (bug):

```
[mode] running against the vanilla DataSource (bug expected)
== after tx1 (withTransaction committed) | open trx: 0 | committed rows: [tx1]
bare INSERT acknowledged (execute() succeeded)
== after bare INSERT       | open trx: 1 [trx=1896 RUNNING rowsModified=1 thread=229] | committed rows: [tx1]
unrelated tx failed as intended -> ROLLBACK
== after unrelated ROLLBACK | open trx: 0 | committed rows: [tx1]

*** BUG REPRODUCED: the acknowledged 'bare' INSERT was silently lost ***
```

Exit code 1 when the acknowledged write was lost.

Note the middle line: the bare INSERT succeeded from the caller's perspective, yet it sits in an
**orphaned open transaction** (`open trx: 1`) instead of being committed. The unrelated
transaction's ROLLBACK then erases it. If the unrelated transaction *commits* instead, the orphan
is committed as a side effect of a stranger's COMMIT — transaction boundaries become entangled
either way.

## Workaround demo

```bash
mvn -q compile exec:java -Dexec.args=fix
```

Wraps the `DataSource` so `Connection.endRequest()` restores a clean state
(`rollback + setAutoCommit(true)`) on every lease-return — the pool calls `endRequest()` on each
recycle, which gives exactly the per-checkin reset semantics 4.x got from the backing pool:

```
[mode] running WITH the endRequest-reset workaround
[fix] endRequest: autocommit=false -> rollback + setAutoCommit(true)
== after tx1 (withTransaction committed) | open trx: 0 | committed rows: [tx1]
bare INSERT acknowledged (execute() succeeded)
== after bare INSERT       | open trx: 0 | committed rows: [tx1, bare]
[fix] endRequest: autocommit=false -> rollback + setAutoCommit(true)
unrelated tx failed as intended -> ROLLBACK
== after unrelated ROLLBACK | open trx: 0 | committed rows: [tx1, bare]
OK: the acknowledged 'bare' INSERT survived
```

Exit code 0.

## Configuration

| env | default |
|---|---|
| `JDBC_URL` | `jdbc:mysql://127.0.0.1:3306/test?useSSL=false&allowPublicKeyRetrieval=true` |
| `JDBC_USER` | `root` |
| `JDBC_PASSWORD` | `repro` |
| `MYSQL_PORT` (compose) | `3306` |

If port 3306 is taken locally: `MYSQL_PORT=3307 docker compose up -d --wait` and
`JDBC_URL='jdbc:mysql://127.0.0.1:3307/test?useSSL=false&allowPublicKeyRetrieval=true' mvn -q compile exec:java`.

## Suggested fix

Either (or both):

1. `JDBCTxOp` — restore auto-commit mode when the transaction ends:
   `finally { conn.setAutoCommit(true); }`
2. `ConnectionImpl.afterUsage()` — actually reset connection state on recycle instead of relying
   on the `endRequest()` no-op hint:
   `if (!conn.getAutoCommit()) { conn.rollback(); conn.setAutoCommit(true); }`
