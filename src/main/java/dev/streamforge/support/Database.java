package dev.streamforge.support;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.transaction.support.TransactionTemplate;
import org.sqlite.SQLiteConfig;
import org.sqlite.SQLiteDataSource;

/**
 * StreamForge's SQLite database. It keeps two pools on the same file: a
 * single-connection writer, so every write transaction is serialized and
 * never hits SQLITE_BUSY, and a small pool of readers, which WAL mode lets run
 * alongside the writer.
 */
public final class Database implements AutoCloseable {
  private final HikariDataSource writer;
  private final HikariDataSource reader;
  private final JdbcTemplate w;
  private final JdbcTemplate r;
  private final TransactionTemplate tx;

  private Database(HikariDataSource writer, HikariDataSource reader) {
    this.writer = writer;
    this.reader = reader;
    this.w = new JdbcTemplate(writer);
    this.r = new JdbcTemplate(reader);
    this.tx = new TransactionTemplate(new DataSourceTransactionManager(writer));
  }

  /** Opens (creating if needed) the database at path and applies the schema. */
  public static Database open(String path) {
    Path parent = Path.of(path).toAbsolutePath().getParent();
    try {
      if (parent != null) Files.createDirectories(parent);
    } catch (IOException e) {
      throw new IllegalStateException("cannot create data directory " + parent, e);
    }
    HikariDataSource writer = pool("streamforge-writer", sqlite(path, true), 1);
    try (Connection c = writer.getConnection()) {
      ScriptUtils.executeSqlScript(c, new ClassPathResource("/schema.sql", Database.class));
    } catch (SQLException e) {
      writer.close();
      throw new IllegalStateException("cannot open database " + path, e);
    }
    HikariDataSource reader = pool("streamforge-reader", sqlite(path, false), 8);
    return new Database(writer, reader);
  }

  private static DataSource sqlite(String path, boolean writer) {
    SQLiteConfig cfg = new SQLiteConfig();
    cfg.setJournalMode(SQLiteConfig.JournalMode.WAL);
    cfg.setSynchronous(SQLiteConfig.SynchronousMode.FULL); // a publish is on disk before we answer
    cfg.enforceForeignKeys(true);
    cfg.setBusyTimeout(10_000);
    if (writer) {
      cfg.setTransactionMode(SQLiteConfig.TransactionMode.IMMEDIATE);
    }
    SQLiteDataSource ds = new SQLiteDataSource(cfg);
    ds.setUrl("jdbc:sqlite:" + path);
    return ds;
  }

  private static HikariDataSource pool(String name, DataSource ds, int size) {
    HikariConfig hc = new HikariConfig();
    hc.setPoolName(name);
    hc.setDataSource(ds);
    hc.setMaximumPoolSize(size);
    hc.setMinimumIdle(1);
    hc.setConnectionTimeout(30_000);
    return new HikariDataSource(hc);
  }

  /** Writes, and reads inside a write transaction. */
  public JdbcTemplate w() {
    return w;
  }

  /** Reads outside a transaction. */
  public JdbcTemplate r() {
    return r;
  }

  /** Runs work in one write transaction; an exception rolls it back. */
  public <T> T tx(java.util.function.Supplier<T> work) {
    return tx.execute(status -> work.get());
  }

  /** As {@link #tx(java.util.function.Supplier)}, without a result. */
  public void txRun(Runnable work) {
    tx.executeWithoutResult(status -> work.run());
  }

  @Override
  public void close() {
    reader.close();
    writer.close();
  }
}
