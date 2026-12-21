package tripstream.spark;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Applies cassandra/ or postgres/migrations in name order, as the make targets do. */
final class Migrations {
  static final Path CASSANDRA = Path.of("../cassandra/migrations");
  static final Path POSTGRES = Path.of("../postgres/migrations");

  private Migrations() {}

  static void apply(Path dir, String extension, Consumer<String> execute) throws IOException {
    List<Path> files;
    try (Stream<Path> s = Files.list(dir)) {
      files = s.filter(p -> p.toString().endsWith(extension)).sorted().toList();
    }
    for (Path f : files) {
      String text =
          Files.readAllLines(f).stream()
              .filter(l -> !l.strip().startsWith("--"))
              .collect(Collectors.joining("\n"));
      Arrays.stream(text.split(";")).map(String::strip).filter(x -> !x.isEmpty()).forEach(execute);
    }
  }
}
