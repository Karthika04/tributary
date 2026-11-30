// Shared build settings for every module in Tributary.
// Each module (storage, broker, client, ...) has its own build.gradle.kts
// for its dependencies; anything common to all of them lives here.

allprojects {
    group = "io.github.karthika04.tributary"
    // A release passes -PreleaseVersion=1.2.3 (the release workflow takes it from the
    // git tag v1.2.3). Every other build is a snapshot.
    version = providers.gradleProperty("releaseVersion").getOrElse("0.1.0-SNAPSHOT")
}

subprojects {
    tasks.withType<JavaCompile>().configureEach {
        // Compile for Java 21 bytecode. Any JDK 21+ (including your JDK 25)
        // can build and run it, and CI can use the newest JDK.
        options.release = 21
        options.encoding = "UTF-8"
        options.compilerArgs.addAll(listOf("-Xlint:all", "-Xlint:-serial", "-Xlint:-processing"))
    }

    // Record the version in every jar, so a running program can report it
    // (TributaryVersion reads it back).
    tasks.withType<Jar>().configureEach {
        val title = project.name
        val implementationVersion = project.version.toString()
        manifest {
            attributes(
                "Implementation-Title" to title,
                "Implementation-Version" to implementationVersion,
            )
        }
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        // Print the full reason when a test fails, instead of a one-line summary.
        testLogging {
            events("failed", "skipped")
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
            showStandardStreams = false
        }
    }
}
