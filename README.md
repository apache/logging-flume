<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Project status

> [!WARNING]
> **As of May 2026 this project is undergoing significant rework! We do not 
> advise using it until it is restablized and a formal release is announced.**
> [It has been marked as dormant by Apache Logging Services consensus on 2024-10-10.](https://lists.apache.org/thread/dg9wro6dp7w95o1x911lbyqxzl808b3l)
> Users are advised to migrate to alternatives.
> For other inquiries, see [the support policy](https://logging.apache.org/support.html).

# Welcome to Apache Flume!

Apache Flume is a distributed, reliable, and available service for efficiently
collecting, aggregating, and moving large amounts of log data. It has a simple
and flexible architecture based on streaming data flows. It is robust and fault
tolerant with tunable reliability mechanisms and many failover and recovery
mechanisms. The system is centrally managed and allows for intelligent dynamic
management. It uses a simple extensible data model that allows for online
analytic application.

The Apache Flume 1.x (NG) code line is a refactoring of the first generation
Flume to solve certain known issues and limitations of the original design.

Apache Flume is open-sourced under the Apache Software Foundation License v2.0.

## Active Flume projects, repos

Apache Flume is developed in several Git repositories.
Each repository is released on its own: the core repository provides the agent, and the other repositories provide additional components.

### Core

* [Flume](https://github.com/apache/logging-flume) (`logging-flume`) contains the Flume agent and the APIs used by all the other components:
    * `flume-sdk` and `flume-core`: the event model, the client SDK and the plugin API,
    * `flume-node`: the agent itself,
    * the built-in channels, sources and sinks, including the `file` and `spillablememory` channels, the `taildir`, `syslog` and `netcat` sources, and the configuration filters,
    * the HTTP, Prometheus and Ganglia monitoring services,
    * `flume-core-bom` and `flume-third-party-bom`, the bills of materials.

### Components

These repositories contain additional sources, sinks and channels, which can be added to the classpath of a Flume agent.

* [HTTP](https://github.com/apache/logging-flume-http) (`logging-flume-http`): `flume-http-source` and `flume-http-sink`, to receive and send events over HTTP or HTTPS.
* [JDBC](https://github.com/apache/logging-flume-jdbc) (`logging-flume-jdbc`): `flume-jdbc-channel`, a channel that stores events in a database.
* [JMS](https://github.com/apache/logging-flume-jms) (`logging-flume-jms`): `flume-jms-source`, to consume events from a JMS queue or topic.
* [Kafka](https://github.com/apache/logging-flume-kafka) (`logging-flume-kafka`): `flume-kafka-source`, `flume-kafka-sink` and `flume-kafka-channel`.
* [MongoDB](https://github.com/apache/logging-flume-mongodb) (`logging-flume-mongodb`): `flume-mongodb-sink`, to write events to MongoDB.
* [RPC](https://github.com/apache/logging-flume-rpc) (`logging-flume-rpc`): the Avro and Thrift RPC protocols used to chain Flume agents and to send events from applications:
    * `flume-avro-client`, `flume-avro-source`, `flume-avro-sink` and `flume-avro-serializer`,
    * `flume-thrift-client`, `flume-thrift-source` and `flume-thrift-sink`,
    * `flume-spooldir-source`, to ingest files dropped in a directory,
    * `flume-embedded-agent`, to run a Flume agent inside an application.

### Framework integrations

* [Spring Boot](https://github.com/apache/logging-flume-spring-boot) (`logging-flume-spring-boot`): `flume-spring-boot`, to assemble a Flume agent from Spring beans.

### Other repositories

These repositories are maintained but never released:

* [Website](https://github.com/apache/logging-flume-site) (`logging-flume-site`): the sources of the https://flume.apache.org/ website.
  The documentation of each component is published from its own repository.
* [Samples](https://github.com/apache/logging-flume-samples) (`logging-flume-samples`): sample applications that send events to Flume and assemble Flume agents, either natively or with Spring Boot.

## Dormant Flume repositories

The following repositories are no longer maintained: they receive no updates and will not be released.

* [Hadoop](https://github.com/apache/logging-flume-hadoop) (`logging-flume-hadoop`): the HDFS, Hive, HBase 2 and Kudu sinks, and the Hadoop credential store configuration filter.
* [IRC](https://github.com/apache/logging-flume-irc) (`logging-flume-irc`): the IRC sink.
* [Legacy](https://github.com/apache/logging-flume-legacy) (`logging-flume-legacy`): the legacy Avro and Thrift sources and the Log4j 1 appender.
* [Morphline](https://github.com/apache/logging-flume-morphline) (`logging-flume-morphline`): the Morphline Solr sink.
* [Scribe](https://github.com/apache/logging-flume-scribe) (`logging-flume-scribe`): the Scribe source.
* [Search](https://github.com/apache/logging-flume-search) (`logging-flume-search`): the Elasticsearch sink.
* [Twitter](https://github.com/apache/logging-flume-twitter) (`logging-flume-twitter`): the Twitter source.

## Documentation

Documentation is included in the binary distribution under the docs directory.
In source form, it can be found in the flume-ng-doc directory.

The Flume 1.x guide and FAQ are available here:

* https://cwiki.apache.org/FLUME
* https://cwiki.apache.org/confluence/display/FLUME/Getting+Started

## Contact us!

* Mailing lists: https://cwiki.apache.org/confluence/display/FLUME/Mailing+Lists
* IRC channel #flume on irc.freenode.net

Bug and Issue tracker.

* https://issues.apache.org/jira/browse/FLUME

## Compiling Flume

Compiling Flume requires the following tools:

* Oracle Java JDK 1.8
* Apache Maven 3.x

Note: The Apache Flume build requires more memory than the default configuration.
We recommend you set the following Maven options:

`export MAVEN_OPTS="-Xms512m -Xmx1024m"`

To compile Flume and build a distribution tarball, run `mvn install` from the
top level directory. The artifacts will be placed under `flume-ng-dist/target/`.
