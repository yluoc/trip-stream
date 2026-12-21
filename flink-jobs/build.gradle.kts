plugins {
    alias(libs.plugins.shadow)
}

val flinkProvided =
    listOf(
        libs.flink.streaming.java,
        libs.flink.clients,
        libs.flink.rocksdb,
        libs.flink.table.runtime,
        // Part of flink-dist in the image; the Kafka connector expects it there.
        libs.flink.connector.base,
        // In the image's lib/ (docker/flink): these register drivers or start static threads
        // that would pin every job's classloader for the TaskManager's lifetime.
        libs.postgres,
        libs.iceberg.flink.runtime,
        libs.iceberg.aws.bundle,
        // Iceberg's Flink catalog loader needs Hadoop's Configuration even with S3FileIO.
        libs.hadoop.client.api,
        libs.hadoop.client.runtime,
    )

dependencies {
    implementation(project(":events"))
    // Provided by the Flink image at runtime.
    flinkProvided.forEach {
        compileOnly(it)
        testImplementation(it)
    }
    implementation(libs.flink.connector.kafka)
    implementation(libs.flink.avro)
    implementation(libs.flink.avro.registry) {
        // Confluent's fork of kafka-clients; the Kafka connector brings Apache's.
        exclude(group = "org.apache.kafka", module = "kafka-clients")
    }
    implementation(libs.cassandra.driver)
    implementation(libs.lettuce)

    testImplementation(libs.flink.test.utils)
    testImplementation(variantOf(libs.flink.streaming.java) { classifier("tests") })
    testImplementation(variantOf(libs.flink.runtime) { classifier("tests") })
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testImplementation(libs.assertj)
    testImplementation(libs.jackson.databind)
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.redpanda)
    testImplementation(libs.testcontainers.cassandra)
}

tasks.shadowJar {
    archiveClassifier = "all"
    mergeServiceFiles()
    isZip64 = true
}

tasks.register<JavaExec>("icebergMigrate") {
    description = "Creates the Iceberg namespace and tables if they do not exist."
    // Runs outside the cluster, so it also needs the Flink classes the image provides.
    classpath = sourceSets["main"].runtimeClasspath + configurations["compileClasspath"]
    mainClass = "tripstream.flink.IcebergMigrate"
}

tasks.register<Test>("failureTest") {
    description = "The failure suite (make test-failure): the compose stack, a real day, injected failures."
    group = "verification"
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform { includeTags("failure") }
    maxHeapSize = "3g"
    testLogging { events("passed", "failed"); showStandardStreams = true }
}
