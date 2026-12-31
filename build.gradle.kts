import net.ltgt.gradle.errorprone.errorprone

plugins {
    java
    jacoco
    id("com.diffplug.spotless") version "8.9.0"
    id("net.ltgt.errorprone") version "5.1.1"
}

group = "io.github.laiwf94"
version = "0.1.0"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

repositories {
    mavenCentral()
}

dependencyLocking {
    lockAllConfigurations()
}

dependencies {
    errorprone("com.google.errorprone:error_prone_core:2.50.0")
    constraints {
        // Error Prone pulls in Guava 33.5.0-jre, which has GHSA-xxph-c9ww-hj94 (#76).
        errorprone("com.google.guava:guava:33.7.2-jre") {
            because("GHSA-xxph-c9ww-hj94 is fixed in 33.7.2")
        }
    }

    testImplementation(platform("org.junit:junit-bom:5.14.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// Examples in src/examples, built only on the public client API. They are not in the jar; the
// tests compile against them and run them on live clusters.
val examples: SourceSet by sourceSets.creating {
    compileClasspath += sourceSets.main.get().output
    runtimeClasspath += sourceSets.main.get().output
}
sourceSets.test {
    compileClasspath += examples.output
    runtimeClasspath += examples.output
}

tasks.jar {
    manifest {
        attributes("Main-Class" to "io.github.laiwf94.keel.Main")
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-parameters", "-Xlint:all,-processing", "-Werror"))
    options.errorprone {
        disableWarningsInGeneratedCode = true
        allErrorsAsWarnings = false
    }
}

tasks.test {
    useJUnitPlatform {
        // Tests that need gigabytes of disk; see largeTest. Tests that need the previous release's
        // jar, built from git history; see upgradeTest.
        excludeTags("large", "upgrade")
    }
    maxHeapSize = "1g"
    // GC pauses and safepoints of the test JVM, so a test that fails on an unexpected election can
    // be matched with a pause (#89, #90). CI uploads build/reports/ when the job fails.
    val jvmLog = layout.buildDirectory.file("reports/test-jvm.log").get().asFile
    jvmArgs("-Xlog:gc,safepoint:file=${jvmLog.absolutePath}:uptime,level,tags")
    doFirst { jvmLog.parentFile.mkdirs() }
    // Simulation seeds: -Dkeel.sim.seeds=N runs N seeds per simulation test, -Dkeel.sim.seed=S
    // replays one, -Dkeel.sim.faults and -Dkeel.sim.steps replay it with only those faults and
    // client steps, and -Dkeel.sim.shrink=true shrinks it (at most -Dkeel.sim.shrink.budget
    // replays).
    // -Dkeel.golden.update=true rewrites the golden files of the wire and disk formats.
    systemProperty("keel.sim.seeds", providers.systemProperty("keel.sim.seeds").getOrElse("1000"))
    listOf("keel.golden.update", "keel.sim.seed", "keel.sim.faults", "keel.sim.steps", "keel.sim.shrink", "keel.sim.shrink.budget")
        .forEach { name -> providers.systemProperty(name).orNull?.let { systemProperty(name, it) } }
    testLogging {
        events("failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
    finalizedBy(tasks.jacocoTestReport)
}

// Tests tagged "large": a follower wiped under load catches up from a 4 GiB snapshot in a JVM with
// a 256 MiB heap. They write about 8 GiB to the temporary directory, so they run in a CI job of
// their own instead of with check.
tasks.register<Test>("largeTest") {
    description = "Runs the tests that need gigabytes of disk."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform {
        includeTags("large")
    }
    testLogging {
        events("passed", "failed")
        showStandardStreams = true
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}

// Tests tagged "upgrade": nodes of the previous release and this one in one cluster. The previous
// release's jar comes from scripts/previous-jar.sh (built from git, or PREVIOUS_JAR), so this needs
// the commit in the local history.
tasks.register<Test>("upgradeTest") {
    description = "Runs the tests that mix the previous release with this one."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform {
        includeTags("upgrade")
    }
    maxHeapSize = "1g"
    // Run when the test JVM starts, not when the build is configured.
    val previousJar = providers.exec {
        commandLine(layout.projectDirectory.file("scripts/previous-jar.sh").asFile.absolutePath)
    }.standardOutput.asText.map { it.trim() }
    jvmArgumentProviders.add(CommandLineArgumentProvider { listOf("-Dkeel.previous.jar=${previousJar.get()}") })
    testLogging {
        events("passed", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}

// Times the linearizability checker against the search it replaced; see LinearizabilityBenchmark.
tasks.register<JavaExec>("linearizabilityBenchmark") {
    description = "Times the linearizability checker on long histories."
    classpath = sourceSets.test.get().runtimeClasspath
    mainClass = "io.github.laiwf94.keel.sim.LinearizabilityBenchmark"
    // Each checker runs in a JVM of its own with these options; a heap of its full size from the
    // start keeps G1 from resizing it during the timed runs.
    minHeapSize = "1g"
    maxHeapSize = "1g"
}

// Times compaction and a new server's catch-up on 1, 4 and 16 GiB; see bench/RESULTS.md.
// -Psizes=1g,4g picks the sizes and -Pdir=/path the directory the data is written to.
tasks.register<JavaExec>("logBenchmark") {
    description = "Times log compaction and snapshot catch-up for large logs."
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "io.github.laiwf94.keel.bench.LogBench"
    // The heap the roadmap allows for a 4 GiB snapshot; the benchmark reports its peak use.
    maxHeapSize = "256m"
    args("--sizes", providers.gradleProperty("sizes").getOrElse("1g,4g,16g"))
    providers.gradleProperty("dir").orNull?.let { args("--dir", it) }
}

jacoco {
    toolVersion = "0.8.15"
}

tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports {
        xml.required = true
        html.required = true
    }
}

tasks.jacocoTestCoverageVerification {
    dependsOn(tasks.test)
    violationRules {
        rule {
            limit {
                counter = "LINE"
                minimum = "0.90".toBigDecimal()
            }
        }
    }
}

tasks.check {
    dependsOn(tasks.jacocoTestCoverageVerification)
}

spotless {
    java {
        googleJavaFormat("1.36.1")
        removeUnusedImports()
        trimTrailingWhitespace()
        endWithNewline()
    }
    kotlinGradle {
        target("*.gradle.kts")
        trimTrailingWhitespace()
        endWithNewline()
    }
}
