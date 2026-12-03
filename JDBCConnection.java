/*-------------------------------------------------------------------------
 *
 *                foreign-data wrapper for JDBC
 *
 * Portions Copyright (c) 2023, TOSHIBA CORPORATION
 *
 * This software is released under the PostgreSQL Licence
 *
 * IDENTIFICATION
 *                jdbc_fdw/JDBCConnection.java
 *
 *-------------------------------------------------------------------------
 */

import java.io.File;
import java.net.URL;
import java.sql.*;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

public class JDBCConnection {
    private Connection conn = null;
    private boolean invalidate;
    private long server_hashvalue; // keep the uint32 val
    private long mapping_hashvalue; // keep the uint32 val

    private int queryTimeoutValue;
    private int fetchSize;
    private static JDBCDriverLoader jdbcDriverLoader;

    /* JDBC connection hash map */
    private static ConcurrentHashMap<Integer, JDBCConnection> ConnectionHash = new ConcurrentHashMap<Integer, JDBCConnection>();

    public JDBCConnection(Connection conn, boolean invalidate, long server_hashvalue, long mapping_hashvalue, int queryTimeoutValue, int fetchSize) {
        this.conn = conn;
        this.fetchSize = fetchSize;
        this.invalidate = invalidate;
        this.server_hashvalue = server_hashvalue;
        this.mapping_hashvalue = mapping_hashvalue;
        this.queryTimeoutValue = queryTimeoutValue;
    }

    /* finalize all actived connection */
    public static void finalizeAllConns(long hashvalue) throws Exception {
        for (JDBCConnection Jconn : ConnectionHash.values()) {
            Jconn.invalidate = true;

            if (Jconn.conn != null) {
                try {
                    Jconn.conn.close();
                } catch (SQLException e) {
                    /* a broken connection may fail to close; it is dropped either way */
                }
                Jconn.conn = null;
            }
        }
    }

    /* finalize connection have given server_hashvalue */
    public static void finalizeAllServerConns(long hashvalue) throws Exception {
        for (JDBCConnection Jconn : ConnectionHash.values()) {
            if (Jconn.server_hashvalue == hashvalue) {
                Jconn.invalidate = true;
                System.out.println("Finalizing " +  Jconn);

                if (Jconn.conn != null) {
                    Jconn.conn.close();
                    Jconn.conn = null;
                }
                break;
            }
        }
    }

    /* finalize connection have given mapping_hashvalue */
    public static void finalizeAllUserMapingConns(long hashvalue) throws Exception {
        for (JDBCConnection Jconn : ConnectionHash.values()) {
            if (Jconn.mapping_hashvalue == hashvalue) {
                Jconn.invalidate = true;
                System.out.println("Finalizing " +  Jconn);

                if (Jconn.conn != null) {
                    Jconn.conn.close();
                    Jconn.conn = null;
                }
                break;
            }
        }
    }

    /* rows fetched per round trip */
    public int getFetchSize() {
        return fetchSize;
    }

    /* get query timeout value */
    public int getQueryTimeout() {
        return queryTimeoutValue;
    }

    public Connection getConnection() {
        return this.conn;
    }

    /*
     * Cancel watchdog.  A JDBC call blocked on a hung server never returns
     * to PostgreSQL, so statement_timeout and query cancel can't take effect
     * (the Advantage driver reads with no socket timeout and ignores
     * setQueryTimeout client-side).  The watchdog polls the backend's
     * QueryCancelPending and ProcDiePending flags; PostgreSQL clears them
     * within milliseconds whenever it can act on them, so a flag still set
     * after STUCK_MS means the backend is stuck in JDBC.  The watchdog then
     * closes the sockets under the cached connections, which makes the
     * blocked call fail; the transaction abort drops the connections and the
     * next query reconnects.
     */
    private static final long POLL_MS = 100;
    private static final long STUCK_MS = 1000;
    private static final java.lang.invoke.VarHandle INT_VIEW =
        java.lang.invoke.MethodHandles.byteBufferViewVarHandle(int[].class, java.nio.ByteOrder.nativeOrder());
    private static Thread watchdog;
    private static java.nio.ByteBuffer cancelFlag;
    private static java.nio.ByteBuffer dieFlag;

    private static boolean cancelPending() {
        return cancelFlag != null
            && ((int) INT_VIEW.getVolatile(cancelFlag, 0) != 0 || (int) INT_VIEW.getVolatile(dieFlag, 0) != 0);
    }

    public static synchronized void startCancelWatchdog(java.nio.ByteBuffer queryCancelPending,
                                                        java.nio.ByteBuffer procDiePending) {
        if (watchdog != null)
            return;
        cancelFlag = queryCancelPending;
        dieFlag = procDiePending;
        watchdog = new Thread(() -> {
            long pendingSince = 0;
            while (true) {
                try {
                    Thread.sleep(POLL_MS);
                } catch (InterruptedException e) {
                    return;
                }
                boolean pending = (int) INT_VIEW.getVolatile(queryCancelPending, 0) != 0
                    || (int) INT_VIEW.getVolatile(procDiePending, 0) != 0;
                long now = System.currentTimeMillis();
                if (!pending) {
                    pendingSince = 0;
                } else if (pendingSince == 0) {
                    pendingSince = now;
                } else if (now - pendingSince >= STUCK_MS) {
                    for (JDBCConnection Jconn : ConnectionHash.values()) {
                        Jconn.invalidate = true;
                        closeSockets(Jconn.conn);
                    }
                    pendingSince = Long.MAX_VALUE;  /* once per stuck episode */
                }
            }
        }, "jdbc_fdw cancel watchdog");
        watchdog.setDaemon(true);
        watchdog.start();
    }

    /* Close every java.net.Socket reachable from obj within a few field hops. */
    private static void closeSockets(Object obj) {
        closeSockets(obj, 0, java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>()));
    }

    private static void closeSockets(Object obj, int depth, java.util.Set<Object> seen) {
        if (obj == null || depth > 4 || !seen.add(obj))
            return;
        if (obj instanceof java.net.Socket) {
            try {
                ((java.net.Socket) obj).close();
            } catch (Exception e) {
                /* already closed */
            }
            return;
        }
        Package pkg = obj.getClass().getPackage();
        if (obj.getClass().isArray() || (pkg != null && pkg.getName().startsWith("java.")))
            return;
        for (Class<?> c = obj.getClass(); c != null && c != Object.class; c = c.getSuperclass()) {
            for (java.lang.reflect.Field f : c.getDeclaredFields()) {
                if (f.getType().isPrimitive() || java.lang.reflect.Modifier.isStatic(f.getModifiers()))
                    continue;
                try {
                    f.setAccessible(true);
                    closeSockets(f.get(obj), depth + 1, seen);
                } catch (Exception e) {
                    /* inaccessible field: skip */
                }
            }
        }
    }

    /* get jdbc connection, create new one if not cached before */
    public static JDBCConnection getConnection(int key, long server_hashvalue, long mapping_hashvalue, String[] options) throws Exception {
        if (ConnectionHash.containsKey(key)) {
            JDBCConnection Jconn = ConnectionHash.get(key);

            if (Jconn.invalidate == false) {
                System.out.println("got connection " + Jconn.getConnection());
                return Jconn;
            }

        }

        return createConnection(key, server_hashvalue, mapping_hashvalue, options);
    }

    /* Make new connection */
    public static JDBCConnection createConnection(int key, long server_hashvalue, long mapping_hashvalue, String[] options) throws Exception {
        Properties jdbcProperties;
        Class<?> jdbcDriverClass = null;
        Driver jdbcDriver = null;
        String driverClassName = options[0];
        String url = options[1];
        String userName = options[2];
        String password = options[3];
        String qTimeoutValue = options[4];
        String fileName = options[5];
        int fetchSize = options.length > 6 ? Integer.parseInt(options[6]) : 0;

        try {
            File JarFile = new File(fileName);
            String jarfile_path = JarFile.toURI().toURL().toString();

            if (jdbcDriverLoader == null) {
                /* If jdbcDriverLoader is being created. */
                jdbcDriverLoader = new JDBCDriverLoader(new URL[] {JarFile.toURI().toURL()});
            } else if (jdbcDriverLoader.CheckIfClassIsLoaded(driverClassName) == null) {
                jdbcDriverLoader.addPath(jarfile_path);
            }

            /* Make connection */
            jdbcDriverClass = jdbcDriverLoader.loadClass(driverClassName);
            jdbcDriver = (Driver) jdbcDriverClass.newInstance();
            jdbcProperties = new Properties();
            jdbcProperties.put("user", userName);
            jdbcProperties.put("password", password);
            /*
             * Connect on a helper thread: an unreachable server can block
             * connect() for a long time, and PostgreSQL can't interrupt this
             * thread meanwhile.  Give up as soon as a cancel is pending.
             */
            final Driver connectDriver = jdbcDriver;
            final Properties connectProperties = jdbcProperties;
            java.util.concurrent.FutureTask<Connection> connecting =
                new java.util.concurrent.FutureTask<>(() -> connectDriver.connect(url, connectProperties));
            Thread connectThread = new Thread(connecting, "jdbc_fdw connect");
            connectThread.setDaemon(true);
            connectThread.start();
            Connection conn = null;
            while (conn == null) {
                try {
                    conn = connecting.get(100, java.util.concurrent.TimeUnit.MILLISECONDS);
                    if (conn == null)
                        break;
                } catch (java.util.concurrent.TimeoutException e) {
                    if (cancelPending())
                        throw new SQLException("canceled while connecting to " + url);
                } catch (java.util.concurrent.ExecutionException e) {
                    throw e.getCause() instanceof Exception ? (Exception) e.getCause() : e;
                }
            }

            if (conn == null)
                throw new SQLException("Cannot connect server: " + url);

            JDBCConnection Jconn = new JDBCConnection(conn, false, server_hashvalue, mapping_hashvalue, Integer.parseInt(qTimeoutValue), fetchSize);

            /* cache new connection */
            System.out.println("Create new connection " + key);
            ConnectionHash.put(key, Jconn);

            return Jconn;
        } catch (Throwable e) {
            throw e;
        }
    }
}
