import org.apache.avro.Schema
import org.apache.avro.compiler.specific.SpecificCompiler
import org.apache.avro.generic.GenericData

buildscript {
    dependencies { classpath(libs.avro.compiler) }
}

plugins { `java-library` }

dependencies {
    api(libs.avro)
}

val schemaDir = rootProject.layout.projectDirectory.dir("schemas")
val generatedDir = layout.buildDirectory.dir("generated-src/avro")

val generateAvro by tasks.registering {
    description = "Generates Java classes from schemas/*.avsc."
    inputs.dir(schemaDir)
    outputs.dir(generatedDir)
    doLast {
        val out = generatedDir.get().asFile
        out.deleteRecursively()
        schemaDir.asFile.listFiles { f -> f.extension == "avsc" }!!.sorted().forEach { f ->
            val compiler = SpecificCompiler(Schema.Parser().parse(f))
            compiler.setStringType(GenericData.StringType.String)
            compiler.setFieldVisibility(SpecificCompiler.FieldVisibility.PRIVATE)
            compiler.compileToDestination(f, out)
        }
    }
}

sourceSets["main"].java.srcDir(generateAvro)

tasks.withType<JavaCompile>().configureEach {
    // Generated code trips several lint warnings we don't control.
    options.compilerArgs.removeAll(listOf("-Werror"))
    options.compilerArgs.add("-Xlint:none")
}
