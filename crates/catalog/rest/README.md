<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Apache Iceberg Rest Catalog Official Native Rust Implementation

[![crates.io](https://img.shields.io/crates/v/iceberg.svg)](https://crates.io/crates/iceberg-catalog-rest)
[![docs.rs](https://img.shields.io/docsrs/iceberg.svg)](https://docs.rs/iceberg/latest/iceberg-catalog-rest/)

This crate contains the official Native Rust implementation of Apache Iceberg Rest Catalog.

See the [API documentation](https://docs.rs/iceberg-catalog-rest/latest) for examples and the full API.

## Encryption

Enable the `aws-kms` feature to select AWS KMS with `encryption.kms-type=aws`, or the Java-compatible
`encryption.kms-impl=org.apache.iceberg.aws.AwsKeyManagementClient`. Set only one selector. With neither
property, no KMS client is created. Other providers and custom implementations require
`with_kms_client_factory`; an injected factory takes precedence over property-based selection.

KMS initialization happens after the REST configuration handshake, using server defaults, client
properties, and server overrides in that order. AWS KMS honors `client.region`, `kms.endpoint`,
`kms.encryption-algorithm-spec` (default `SYMMETRIC_DEFAULT`), and `kms.data-key-spec` (default `AES_256`).
Region and credentials otherwise use the AWS SDK's default configuration. Java client-factory and
credential-provider classes are not loaded by Rust; supply a custom factory or an
`iceberg_kms_aws::AwsKmsClientFactory::with_client` override for custom AWS configuration.
