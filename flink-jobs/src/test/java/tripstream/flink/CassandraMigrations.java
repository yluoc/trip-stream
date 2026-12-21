package tripstream.flink;

import com.datastax.oss.driver.api.core.CqlSession;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Applies cassandra/migrations/*.cql in name order, as make cassandra-migrate does with cqlsh. */
final class CassandraMigrations {
  static final Path DIR = Path.of("../cassandra/migrations");

  private CassandraMigrations() {}

  static void apply(CqlSession session, Path dir) throws IOException {
    List<Path> files;
    try (Stream<Path> s = Files.list(dir)) {
      files = s.filter(p -> p.toString().endsWith(".cql")).sorted().toList();
    }
    for (Path f : files) {
      String cql =
          Files.readAllLines(f).stream()
              .filter(l -> !l.strip().startsWith("--"))
              .collect(Collectors.joining("\n"));
      Arrays.stream(cql.split(";"))
          .map(String::strip)
          .filter(x -> !x.isEmpty())
          .forEach(session::execute);
    }
  }
}
