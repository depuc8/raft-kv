import com.google.protobuf.gradle.id

plugins {
    java
    application
    id("com.google.protobuf") version "0.9.5"
    id("com.gradleup.shadow") version "8.3.5"
}

group = "raftkv"
version = "0.1.0"

val grpcVersion = "1.68.1"
val protobufVersion = "3.25.5"

repositories {
    mavenCentral()
}

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(21))
    }
}

dependencies {
    implementation("io.grpc:grpc-netty-shaded:$grpcVersion")
    implementation("io.grpc:grpc-protobuf:$grpcVersion")
    implementation("io.grpc:grpc-stub:$grpcVersion")
    implementation("com.google.protobuf:protobuf-java:$protobufVersion")
    implementation("org.hdrhistogram:HdrHistogram:2.2.2")
    compileOnly("org.apache.tomcat:annotations-api:6.0.53")

    testImplementation(platform("org.junit:junit-bom:5.11.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

protobuf {
    protoc {
        artifact = "com.google.protobuf:protoc:$protobufVersion"
    }
    plugins {
        id("grpc") {
            artifact = "io.grpc:protoc-gen-grpc-java:$grpcVersion"
        }
    }
    generateProtoTasks {
        all().forEach { task ->
            task.plugins {
                id("grpc")
            }
        }
    }
}

application {
    mainClass.set("raftkv.server.RaftServerMain")
}

tasks.withType<JavaCompile> {
    options.encoding = "UTF-8"
    options.compilerArgs.add("-Xlint:unchecked")
}

tasks.test {
    useJUnitPlatform {
        // Long randomized runs are opt-in: ./gradlew test -Pfuzz
        if (!project.hasProperty("fuzz")) {
            excludeTags("fuzz")
        }
    }
    maxHeapSize = "2g"
    systemProperties(System.getProperties().filter { (k, _) -> k.toString().startsWith("raftkv.") }
        .mapKeys { it.key.toString() })
    project.properties.filter { it.key.startsWith("raftkv.") }
        .forEach { (k, v) -> systemProperty(k, v.toString()) }
    testLogging {
        events("passed", "skipped", "failed")
        showStandardStreams = project.hasProperty("verbose")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}

// Fat jar (service files merged for gRPC) so server, CLI and benchmark run with plain `java -cp`.
tasks.shadowJar {
    archiveClassifier.set("all")
    mergeServiceFiles()
}
