#!/usr/bin/env bash
# Sourced by the chaos runner and its self-tests. Every tool image a run starts is pinned here by a
# registry-qualified digest: the Apache Kafka 3.9.1 broker and topic administration image, the kcat
# 1.7.1 producer and consumer, the Alpine 3.22.6 probe, observer and event-marker image, the Python
# 3.13.18 Alpine image that runs the endpoint client, the PostgreSQL 17.11 Alpine server that the
# lifetimes scenario's pooled emitters write to, the Eclipse Mosquitto 2.0.23 image that runs the
# kept-records scenario's MQTT broker, load and observer, and the qualified fault injectors, Pumba
# 1.2.1 and the nettools helper published with it. The iceberg-commit-drop scenario adds its Iceberg
# destination, the RustFS 1.1.0 object store, the AWS CLI 2.17.65 that creates its bucket and the
# Iceberg 1.10.1 REST catalog fixture, and the Ubuntu 24.04 image whose mkfs.ext4, mount and
# fsfreeze the storage stall's privileged helper runs. A moved-branch run that crashes all three nodes
# adds CoreDNS 1.14.1, its own name server. The snowflake-appends scenario adds the Fakesnow 0.15.0
# SQL API emulator, whose HTTPS front runs in the Python image. The BigQuery fixture adds grpcurl
# 1.9.3, which makes its one gRPC request. Every one of them except kcat is pinned by
# multi-architecture index digest; kcat 1.7.1 is published for linux/amd64 only, so its digest names
# that single manifest.

# shellcheck disable=SC2034
chaos_kafka_image="docker.io/apache/kafka@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed"
# shellcheck disable=SC2034
chaos_kcat_image="docker.io/edenhill/kcat@sha256:8f16a5fed099931ce1122420b7473efe467ff9841d53680b99db25dd1723d711"
# shellcheck disable=SC2034
chaos_probe_image="docker.io/library/alpine@sha256:5291449c3df73caf6ed85e649dec1b9e818b39a5d8c871e97afc13e9cd5e8fa8"
# shellcheck disable=SC2034
chaos_postgres_image="docker.io/library/postgres@sha256:266d3c257594e195b309ae9d1805e54c788f1d7b375f56bf6c367aac6c917e7b"
# shellcheck disable=SC2034
chaos_mosquitto_image="docker.io/library/eclipse-mosquitto@sha256:6a332cc7a8dbe011cbc076180cbb76b37c6f0f55809682ea08e7980ef0112ad9"
# shellcheck disable=SC2034
chaos_python_image="docker.io/library/python@sha256:bbc0290146ebe0a8b9a8ed07d3f2c7bdeb4d917fc93300a4e47490c8b5a11b48"
# shellcheck disable=SC2034
chaos_pumba_image="ghcr.io/alexei-led/pumba@sha256:780505fe261932765921c94a23e24bda107c72927654c26a5893a238d7708bf0"
# shellcheck disable=SC2034
chaos_nettools_image="ghcr.io/alexei-led/pumba-alpine-nettools@sha256:bdcfacdd0c42f64cd280319d6dd5d3911f33425ce4a5168bb1b7de9570b72cd1"
# shellcheck disable=SC2034
chaos_name_server_image="docker.io/coredns/coredns@sha256:82b57287b29beb757c740dbbe68f2d4723da94715b563fffad5c13438b71b14a"
# shellcheck disable=SC2034
chaos_object_store_image="docker.io/rustfs/rustfs@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620"
# shellcheck disable=SC2034
chaos_aws_cli_image="docker.io/amazon/aws-cli@sha256:0b87fc99cea4a0ea8512b80a297264af7685414f3b6c8c385b57d7fc817b67c7"
# shellcheck disable=SC2034
chaos_iceberg_catalog_image="docker.io/apache/iceberg-rest-fixture@sha256:f7d679d30ac9c640bdeb2c015dff533cd3c8f1c7d491ebcb5d436f9a42db1d6f"
# shellcheck disable=SC2034
chaos_grpc_client_image="docker.io/fullstorydev/grpcurl@sha256:085e183ca334eb4e81ca81ee12cbb2b2737505d1d77f5e33dabc5d066593d998"
# shellcheck disable=SC2034
chaos_storage_image="docker.io/library/ubuntu@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09"
# shellcheck disable=SC2034
chaos_snowflake_image="ghcr.io/tekumara/fakesnow@sha256:e7eae30673b1d7090a4525f329ac367f973e9d6a8c9e028acc50bff5e6594ddb"
