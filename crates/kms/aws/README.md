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

# AWS KMS

`AwsKeyManagementClient` implements Iceberg's `KeyManagementClient` with the AWS SDK.
It supports key wrapping, unwrapping, and data-key generation.

Pass a configured `aws_sdk_kms::Client` to `AwsKeyManagementClient::new`. The SDK client
owns credentials, endpoint selection, TLS, retries, and timeouts. Supply the resulting
client through a catalog's `KmsClientFactory` or `TableBuilder::kms_client`.

`AwsKmsClientFactory::default()` configures the SDK using Iceberg's `client.region` and `kms.endpoint`
properties, falling back to the SDK's region and credential provider chains. Algorithm and key size
come from `kms.encryption-algorithm-spec` and `kms.data-key-spec`, defaulting to `SYMMETRIC_DEFAULT`
and `AES_256`. `AwsKmsClientFactory::with_client` preserves those Iceberg properties while using a
caller-supplied SDK client. Java client and credential-provider classes require a custom Rust client.
