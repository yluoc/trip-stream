plugins {
    alias(libs.plugins.shadow)
}

// In the image's jars/ (docker/spark), on every driver and executor.
val sparkProvided =
    listOf(libs.spark.sql, libs.iceberg.spark.runtime, libs.iceberg.aws.bundle, libs.postgres)

dependencies {
    implementation(project(":tables"))
    sparkProvided.forEach {
        compileOnly(it)
        testImplementation(it)
    }
    implementation(libs.cassandra.driver)
    implementation(libs.prometheus.core)
    implementation(libs.prometheus.pushgateway)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testImplementation(libs.assertj)
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.cassandra)
}

tasks.shadowJar {
    archiveClassifier = "all"
    mergeServiceFiles()
}

// What spark-submit adds for Java 17 (Spark's JavaModuleOptions); tests start Spark themselves.
val sparkJvmArgs =
    listOf(
        "-XX:+IgnoreUnrecognizedVMOptions",
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
        "--add-opens=java.base/java.io=ALL-UNNAMED",
        "--add-opens=java.base/java.net=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/java.util=ALL-UNNAMED",
        "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
        "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
        "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
        "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
        "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
        "-Djdk.reflect.useDirectMethodHandle=false",
        "-Dio.netty.tryReflectionSetAccessible=true",
    )

tasks.withType<Test>().configureEach { jvmArgs(sparkJvmArgs) }
