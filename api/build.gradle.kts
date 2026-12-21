plugins {
    alias(libs.plugins.spring.boot)
}

val bench: SourceSet by sourceSets.creating {
    compileClasspath += sourceSets.main.get().output + sourceSets.main.get().compileClasspath
    runtimeClasspath += output + compileClasspath + sourceSets.main.get().runtimeClasspath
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

// make bench-api runs the app from main plus the bench source set (its profiles), outside the
// production jar.
tasks.register<JavaExec>("benchRun") {
    description = "Runs the API with the bench source set on the classpath."
    classpath = bench.runtimeClasspath
    mainClass = "tripstream.api.ApiApplication"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
}

tasks.bootJar {
    archiveFileName = "api.jar"
}

// make test compiles the bench profile, so it can't rot between benchmark runs.
tasks.test {
    dependsOn(bench.classesTaskName)
}
