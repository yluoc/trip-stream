plugins {
    alias(libs.plugins.spotless) apply false
    alias(libs.plugins.shadow) apply false
    alias(libs.plugins.spring.boot) apply false
}

val gjf = libs.versions.google.java.format.get()

subprojects {
    apply(plugin = "java")
    apply(plugin = "com.diffplug.spotless")

    extensions.configure<JavaPluginExtension> {
        // The flink:2.3.1 image runs Java 17.
        toolchain.languageVersion = JavaLanguageVersion.of(17)
    }

    extensions.configure<com.diffplug.gradle.spotless.SpotlessExtension> {
        java {
            target("src/**/*.java")
            googleJavaFormat(gjf)
        }
    }

    tasks.withType<JavaCompile>().configureEach {
        options.compilerArgs.addAll(listOf("-Xlint:all,-serial,-processing", "-Werror"))
    }

    // Flink's test harnesses declare close() throws InterruptedException.
    tasks.named<JavaCompile>("compileTestJava") { options.compilerArgs.add("-Xlint:-try") }

    tasks.named<Test>("test") {
        useJUnitPlatform { excludeTags("integration", "failure") }
        maxHeapSize = "2g"
    }

    val sourceSets = extensions.getByType<SourceSetContainer>()
    tasks.register<Test>("integrationTest") {
        description = "Tests tagged integration; they need Docker."
        group = "verification"
        testClassesDirs = sourceSets["test"].output.classesDirs
        classpath = sourceSets["test"].runtimeClasspath
        useJUnitPlatform { includeTags("integration") }
        maxHeapSize = "4g"
        shouldRunAfter("test")
    }
}
