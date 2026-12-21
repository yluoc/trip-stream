rootProject.name = "tripstream"

dependencyResolutionManagement {
    repositories {
        mavenCentral()
        // flink-avro-confluent-registry depends on Confluent's registry client.
        exclusiveContent {
            forRepository { maven("https://packages.confluent.io/maven/") }
            filter { includeGroup("io.confluent") }
        }
    }
}

include("events", "tables", "flink-jobs", "spark-jobs", "freshness", "api")
