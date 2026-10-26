plugins {
    // Lets Gradle download a JDK 21 toolchain if none is installed.
    id("org.gradle.toolchains.foojay-resolver-convention") version "0.9.0"
}

rootProject.name = "raft-kv"
