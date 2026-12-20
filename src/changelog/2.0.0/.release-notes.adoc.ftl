////
    Licensed to the Apache Software Foundation (ASF) under one or more
    contributor license agreements.  See the NOTICE file distributed with
    this work for additional information regarding copyright ownership.
    The ASF licenses this file to You under the Apache License, Version 2.0
    (the "License"); you may not use this file except in compliance with
    the License.  You may obtain a copy of the License at

         https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
////

${"[#release-notes-" + release.version?replace("[^a-zA-Z0-9]", "-", "r") + "]"}
== ${release.version}

<#if release.date?has_content>Release date:: ${release.date}</#if>

Apache Flume 2.0.0 is a new major release, which concentrates on modularisation:

* Flume requires Java 17.
* Client applications depend on `flume-sdk`, which only contains the client API.
Plugins and agents depend on `flume-core`, as they depended on `flume-ng-core` in Flume 1.x.
* Every package belongs to a single artifact, and the public packages are exported to JPMS and OSGi.
* All artifacts are published under the `org.apache.flume` groupId and without `ng` in their names, e.g. `flume-ng-core` becomes `flume-core`.
* Components register their `type` aliases with `ServiceLoader`.

Many components were removed from the main release.
The following ones will be released as separate sub-projects, with their own version numbers:

* the Avro and Thrift clients, sources and sinks, and the spooling directory source (`logging-flume-rpc`),
* the HTTP source and sink (`logging-flume-http`),
* the JDBC channel (`logging-flume-jdbc`),
* the JMS source (`logging-flume-jms`),
* the Kafka source, channel and sink (`logging-flume-kafka`),
* the MongoDB sink (`logging-flume-mongodb`),
* the Spring Boot support (`logging-flume-spring-boot`).

The other ones are dormant: the HDFS, Hive, HBase and Kudu sinks, the IRC sink, the Morphline Solr sink, the Scribe and Twitter sources, and the legacy Avro and Thrift sources.

<#include "../.changelog.adoc.ftl">
