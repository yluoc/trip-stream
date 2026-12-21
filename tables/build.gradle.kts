plugins { `java-library` }

dependencies {
    // Each engine brings Iceberg in its own runtime jar (docker/flink, docker/spark).
    compileOnly(libs.iceberg.core)
    compileOnly(libs.iceberg.aws.bundle)
}

val migrateRuntime by configurations.creating

dependencies {
    migrateRuntime(libs.iceberg.core)
    migrateRuntime(libs.iceberg.aws)
    migrateRuntime(libs.iceberg.aws.bundle)
    migrateRuntime(libs.postgres)
}

tasks.register<JavaExec>("icebergMigrate") {
    description = "Creates the buckets, the Iceberg namespace and missing tables; converges the rest."
    classpath = sourceSets["main"].output + migrateRuntime
    mainClass = "tripstream.tables.IcebergMigrate"
}
