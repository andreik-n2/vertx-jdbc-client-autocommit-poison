import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.jdbcclient.JDBCPool;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Reproducer for: pooled connections permanently keep autocommit=false after any
 * transaction (vertx-jdbc-client 5.x), causing silent write loss for subsequent
 * auto-commit queries.
 *
 * The sql-client pool is created with max size 1 so every lease reuses the same
 * physical connection, which makes the poisoning deterministic:
 *
 *   1. a successful withTransaction leaves the connection with autocommit=false
 *      (JDBCTxOp ends COMMIT/ROLLBACK with `finally { conn.setAutoCommit(false) }`,
 *      and the recycle hook Connection.endRequest() is a no-op, so nothing resets it)
 *   2. a bare INSERT is acknowledged but runs in a silent implicit transaction
 *      (visible as an orphaned trx in information_schema.innodb_trx)
 *   3. an unrelated failing withTransaction on the same pooled connection ROLLBACKs
 *      the orphan away: the acknowledged INSERT from step 2 is permanently lost
 *
 * Run with argument "fix" to wrap the DataSource so that endRequest() restores a
 * clean state on every lease-return — the loss disappears.
 *
 * Exit code: 1 = bug reproduced (acknowledged write lost), 0 = write survived.
 */
public class Repro {

    static final String URL = env("JDBC_URL",
            "jdbc:mysql://127.0.0.1:3306/test?useSSL=false&allowPublicKeyRetrieval=true");
    static final String USER = env("JDBC_USER", "root");
    static final String PASS = env("JDBC_PASSWORD", "repro");

    public static void main(String[] args) throws Exception {
        boolean fix = args.length > 0 && args[0].equals("fix");

        // schema setup through an independent plain-JDBC connection
        try (Connection admin = DriverManager.getConnection(URL, USER, PASS);
             Statement st = admin.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS t (id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(64))");
            st.execute("TRUNCATE TABLE t");
        }

        Vertx vertx = Vertx.vertx();
        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(URL);
        hc.setUsername(USER);
        hc.setPassword(PASS);
        hc.setMaximumPoolSize(2);
        DataSource ds = new HikariDataSource(hc);
        if (fix) {
            System.out.println("[mode] running WITH the endRequest-reset workaround");
            ds = withEndRequestReset(ds);
        } else {
            System.out.println("[mode] running against the vanilla DataSource (bug expected)");
        }
        Pool pool = JDBCPool.pool(vertx, ds, new PoolOptions().setMaxSize(1));

        // 1) any successful transaction leaves the single pooled connection with autocommit=false
        await(pool.withTransaction(c -> c.query("INSERT INTO t(v) VALUES ('tx1')").execute()));
        report("after tx1 (withTransaction committed)");

        // 2) bare auto-commit insert: acknowledged, but silently uncommitted on the poisoned connection
        await(pool.query("INSERT INTO t(v) VALUES ('bare')").execute());
        System.out.println("bare INSERT acknowledged (execute() succeeded)");
        report("after bare INSERT      ");

        // 3) an unrelated FAILING transaction on the same pooled connection triggers ROLLBACK
        try {
            await(pool.withTransaction(c -> c.query("INSERT INTO t(v) VALUES ('tx2')").execute()
                    .compose(r -> c.query("SELECT * FROM definitely_missing_table").execute())));
        } catch (Exception e) {
            System.out.println("unrelated tx failed as intended -> ROLLBACK");
        }
        report("after unrelated ROLLBACK");

        boolean lost = !committedRows().contains("bare");
        System.out.println();
        System.out.println(lost
                ? "*** BUG REPRODUCED: the acknowledged 'bare' INSERT was silently lost ***"
                : "OK: the acknowledged 'bare' INSERT survived");

        vertx.close();
        System.exit(lost ? 1 : 0);
    }

    // --- the workaround: reset transactional state whenever the pool recycles a lease ---

    /**
     * Delegating DataSource whose connections restore a clean transactional state in
     * endRequest(). The 5.x pool invokes endRequest() on every lease-return
     * (FakeDriver.BEFORE_RECYCLE -> ConnectionImpl.afterUsage()), inside executeBlocking,
     * so the blocking JDBC calls are safe. Implemented with dynamic proxies to stay short;
     * a production version would use a plain delegating wrapper.
     */
    static DataSource withEndRequestReset(DataSource ds) {
        return (DataSource) Proxy.newProxyInstance(Repro.class.getClassLoader(),
                new Class<?>[]{DataSource.class}, (proxy, method, args) -> {
                    Object result = call(ds, method, args);
                    if (method.getName().equals("getConnection")) {
                        Connection real = (Connection) result;
                        return Proxy.newProxyInstance(Repro.class.getClassLoader(),
                                new Class<?>[]{Connection.class}, (p, m, a) -> {
                                    if (m.getName().equals("endRequest") && !real.getAutoCommit()) {
                                        System.out.println("[fix] endRequest: autocommit=false -> rollback + setAutoCommit(true)");
                                        real.rollback();
                                        real.setAutoCommit(true);
                                    }
                                    return call(real, m, a);
                                });
                    }
                    return result;
                });
    }

    static Object call(Object target, Method m, Object[] args) throws Throwable {
        try {
            return m.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    // --- helpers: server-side truth from an independent connection ---

    static void report(String label) throws Exception {
        // information_schema.innodb_trx is served from a snapshot cache refreshed at most
        // every 100ms; without a settle delay a fast run reads a stale (pre-statement) snapshot.
        Thread.sleep(250);
        try (Connection admin = DriverManager.getConnection(URL, USER, PASS);
             Statement st = admin.createStatement();
             ResultSet trx = st.executeQuery(
                     "SELECT trx_id, trx_state, trx_rows_modified, trx_mysql_thread_id FROM information_schema.innodb_trx")) {
            StringBuilder open = new StringBuilder();
            int count = 0;
            while (trx.next()) {
                count++;
                open.append(String.format(" [trx=%s %s rowsModified=%d thread=%d]",
                        trx.getString(1), trx.getString(2), trx.getLong(3), trx.getLong(4)));
            }
            System.out.printf("== %s | open trx: %d%s | committed rows: %s%n",
                    label, count, open, committedRows());
        }
    }

    static List<String> committedRows() throws Exception {
        List<String> rows = new ArrayList<>();
        try (Connection admin = DriverManager.getConnection(URL, USER, PASS);
             Statement st = admin.createStatement();
             ResultSet rs = st.executeQuery("SELECT v FROM t ORDER BY id")) {
            while (rs.next()) {
                rows.add(rs.getString(1));
            }
        }
        return rows;
    }

    static <T> T await(Future<T> future) throws Exception {
        return future.toCompletionStage().toCompletableFuture().get(15, TimeUnit.SECONDS);
    }

    static String env(String name, String def) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? def : v;
    }
}
