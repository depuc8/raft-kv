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
        // Long randomized runs are opt-in: ./gradlew test -PfuzzTests
        if (!project.hasProperty("fuzzTests")) {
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

// Randomized fault-injection runs checked with Porcupine:
//   ./gradlew fuzz -Pseeds=1000 [-Pstart=1] [-Pbug=staleLocalReads] [-PstopOnFirst]
tasks.register<JavaExec>("fuzz") {
    group = "verification"
    description = "Run randomized fault-injection seeds and check linearizability"
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass.set("raftkv.harness.FuzzMain")
    workingDir = projectDir
    maxHeapSize = "4g"
    val a = mutableListOf("--seeds", (project.findProperty("seeds") ?: "100").toString(),
        "--start", (project.findProperty("start") ?: "1").toString())
    project.findProperty("bug")?.let { a += listOf("--bug", it.toString(), "--out", "build/fuzz-$it") }
    if (project.hasProperty("stopOnFirst")) a += "--stop-on-first"
    args = a
}

// Benchmarks on the real gRPC transport, one process per node:
//   ./gradlew bench -Pexperiments=cluster,fsync,batching,reads,load,failover,sim-failover
tasks.register<JavaExec>("bench") {
    group = "benchmark"
    description = "Run throughput/latency/failover benchmarks and write bench/results/*.csv"
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass.set("raftkv.bench.BenchMain")
    workingDir = projectDir
    maxHeapSize = "2g"
    args = listOfNotNull(project.findProperty("experiments")?.toString(), project.findProperty("seconds")?.toString())
}

// One-command local 3-node cluster: ./gradlew cluster   (Ctrl-C to stop)
tasks.register<JavaExec>("cluster") {
    group = "application"
    description = "Run a 3-node cluster on localhost:7000-7002"
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass.set("raftkv.server.LocalClusterMain")
    workingDir = projectDir
    standardInput = System.`in`
}

// Command-line client: ./gradlew kv --args="put k v"
tasks.register<JavaExec>("kv") {
    group = "application"
    description = "Command-line client against localhost:7000-7002"
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass.set("raftkv.client.KvCli")
    workingDir = projectDir
}
