import org.gradle.jvm.toolchain.JavaLanguageVersion
import org.gradle.jvm.toolchain.JavaToolchainService

plugins {
    `java-library`
}

group = "io.github.jane"
version = "0.1.0"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
    withSourcesJar()
    withJavadocJar()
}

repositories {
    mavenCentral()
}

dependencies {
    // No runtime dependencies: the library is pure java.base.
    testImplementation(platform("org.junit:junit-bom:5.11.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.compilerArgs.add("-Xlint:all")
}

tasks.test {
    useJUnitPlatform()
}

// Runs the conveyor throughput benchmark (jane.bench.ThroughputBenchmark)
// on the same Java 25 toolchain the project compiles with.
// Optional knobs: -PbenchCount=<messages per round> -PbenchRounds=<rounds>
val bench = tasks.register<JavaExec>("bench")
{
    group = "benchmark"
    description = "Measures the throughput of jane.Conveyor on the current hardware."

    val javaToolchains = project.extensions.getByType(JavaToolchainService::class.java)
    javaLauncher.set(
        javaToolchains.launcherFor {
            languageVersion.set(JavaLanguageVersion.of(25))
        }
    )

    mainClass.set("jane.bench.ThroughputBenchmark")
    classpath = sourceSets["test"].runtimeClasspath

    listOf("benchCount", "benchRounds").forEach { name ->
        project.findProperty(name)?.let { args(it.toString()) }
    }
}
