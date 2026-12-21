plugins {
    alias(libs.plugins.shadow)
}

dependencies {
    implementation(project(":tables"))
    implementation(libs.iceberg.core)
    implementation(libs.iceberg.aws)
    implementation(libs.iceberg.aws.bundle)
    implementation(libs.postgres)
    implementation(libs.cassandra.driver)
    implementation(libs.lettuce)
    implementation(libs.prometheus.core)
    implementation(libs.prometheus.httpserver)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testImplementation(libs.assertj)
}

tasks.shadowJar {
    archiveClassifier = "all"
    mergeServiceFiles()
    manifest { attributes["Main-Class"] = "tripstream.freshness.FreshnessExporter" }
}
