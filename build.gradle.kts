plugins {
    kotlin("jvm") version "2.1.20"
}

group = "com.codehun7er"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    implementation("com.fasterxml.jackson.core:jackson-databind:2.18.2")
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin:2.18.2")
    testImplementation(kotlin("test"))
}

tasks.test {
    useJUnitPlatform()
}

kotlin {
    jvmToolchain(21)
}

tasks.register<JavaExec>("runCoordinator") {
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.codehun7er.coordinator.CoordinatorMainKt")
    standardInput = System.`in`
}

tasks.register<JavaExec>("runParticipant") {
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.codehun7er.participant.ParticipantMainKt")
    standardInput = System.`in`
}

tasks.register<JavaExec>("runCli") {
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.codehun7er.cli.CliMainKt")
    standardInput = System.`in`
}
