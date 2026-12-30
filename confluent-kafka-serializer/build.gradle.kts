plugins {
    id("library-module-conventions")
    id("library-publish-conventions")
    kotlin("plugin.serialization")
}

description = "Avro4k's module to enable (de)serializing kotlin classes and other native types in avro, with a schema registry."

val oldestSupportedConfluentVersion = "8.3.2"

// each getDatumReader signature of each supported release line, the test task itself running the catalog version
val confluentVersionsWithOwnTestTask = listOf(oldestSupportedConfluentVersion, "8.3.3", "8.3.4", "8.4.0", "8.4.1")

dependencies {
    implementation(project(":core"))
    implementation(kotlin("reflect"))

    api(libs.confluent.kafka.avro.serializer) {
        version {
            // AbstractKafkaAvroSerializer.serializeImpl has a breaking change starting from 8.3.0
            // AbstractKafkaAvroDeserializer.getDatumReader has a breaking change starting from 8.3.2 where they added a writerSchemaId param,
            // then 8.3.3 and 8.4.1 added a subject param
            strictly("[$oldestSupportedConfluentVersion,)")
            prefer(libs.confluent.kafka.avro.serializer.get().version!!)
        }
        // avro4k declares its own avro dependency
        exclude(group = "org.apache.avro")
        exclude(group = "org.apache.commons", module = "commons-compress")
    }
    testImplementation(libs.kotest.junit5)
    testImplementation(libs.kotest.core)
    testImplementation(libs.mockk)
}

val confluentSerializerModule = libs.confluent.kafka.avro.serializer.get().module
confluentVersionsWithOwnTestTask.forEach { confluentVersion ->
    val taskSuffix = confluentVersion.replace('.', '_')
    val runtimeClasspath = configurations.resolvable("testRuntimeClasspathConfluent$taskSuffix") {
        extendsFrom(configurations.testImplementation.get(), configurations.testRuntimeOnly.get())
        attributes.addAllLater(configurations.testRuntimeClasspath.get().attributes)
        resolutionStrategy.eachDependency {
            if (requested.module == confluentSerializerModule) useVersion(confluentVersion)
        }
    }
    val confluentTest = tasks.register<Test>("testConfluent$taskSuffix") {
        description = "Runs the tests against Confluent $confluentVersion."
        group = LifecycleBasePlugin.VERIFICATION_GROUP
        testClassesDirs = sourceSets.test.get().output.classesDirs
        classpath = sourceSets.test.get().output + sourceSets.main.get().output + runtimeClasspath.get()
    }
    tasks.test { dependsOn(confluentTest) }
}

repositories {
    maven("https://packages.confluent.io/maven")
}