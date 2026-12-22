plugins {
    alias(libs.plugins.spring.boot)
}

dependencies {
    // A platform rather than the dependency-management plugin: versions the BOM doesn't list,
    // or lists lower (Testcontainers 2), stay as the catalog pins them.
    implementation(platform(libs.spring.boot.bom))
    implementation(libs.spring.boot.starter.web)
    implementation(libs.spring.boot.starter.validation)
    implementation(libs.spring.boot.starter.actuator)
    implementation(libs.spring.boot.starter.graphql)
    implementation(libs.spring.boot.starter.data.redis)
    implementation(libs.spring.boot.starter.jdbc)
    implementation(libs.flyway.postgresql)
    implementation(libs.caffeine)
    implementation(libs.micrometer.prometheus)
    implementation(libs.cassandra.driver)
    runtimeOnly(libs.postgres)

    testImplementation(libs.spring.boot.starter.test)
    testImplementation(libs.spring.graphql.test)
    testImplementation(project(":tables"))
    // ServingStores reads the column list from the Iceberg schema.
    testRuntimeOnly(libs.iceberg.core)
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.cassandra)
    testImplementation(libs.postgres)
}

tasks.bootJar {
    archiveFileName = "api.jar"
}
