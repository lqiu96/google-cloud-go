// Copyright 2023 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package credentials provides support for making OAuth2 authorized and
// authenticated HTTP requests to Google APIs. It supports the Web server flow,
// client-side credentials, service accounts, Google Compute Engine service
// accounts, Google App Engine service accounts and workload identity federation
// from non-Google cloud platforms.
//
// A brief overview of the package follows. For more information, please read
// https://developers.google.com/accounts/docs/OAuth2
// and
// https://developers.google.com/accounts/docs/application-default-credentials.
// For more information on using workload identity federation, refer to
// https://cloud.google.com/iam/docs/how-to#using-workload-identity-federation.
//
// # Credentials
//
// The [cloud.google.com/go/auth.Credentials] type represents Google
// credentials, including Application Default Credentials.
//
// Use [DetectDefault] to obtain Application Default Credentials.
//
// Application Default Credentials support workload identity federation to
// access Google Cloud resources from non-Google Cloud platforms including Amazon
// Web Services (AWS), Microsoft Azure or any identity provider that supports
// OpenID Connect (OIDC). Workload identity federation is recommended for
// non-Google Cloud environments as it avoids the need to download, manage, and
// store service account private keys locally.
//
// # Workforce Identity Federation
//
// For more information on this feature see [cloud.google.com/go/auth/credentials/externalaccount].
/*
# Credential scoping, token caching, and refresh lifecycle

OAuth 2.0 scoping behavior varies across Google Cloud credential types: service account keys require explicit OAuth 2.0 scopes (with self-signed JWT access disabled) when targeting regional or Private Service Connect endpoints that reject self-signed JWTs, whereas developer CLI login credentials (`authorized_user`) already carry fixed scopes and must not be forced through service-account-only scoping paths.

Credentials fetch access tokens lazily and cache them until near expiry, so share one credential instance across requests rather than reading uninitialized tokens on startup or recreating credentials per call. When an endpoint returns HTTP 401 (`invalid_token`), force a token refresh and retry once. For externally supplied bearer tokens, attach a refresh callback when available and reject expired static tokens locally without sending an expired `Authorization` header.

- `credentials.DetectDefault(&credentials.DetectOptions{Scopes: ...})` detects and handles both `service_account` and `authorized_user` ADC (whereas `NewCredentialsFromFile` enforces a single declared `CredType`), and defaults `UseSelfSignedJWT` to `false` so service accounts exchange OAuth 2.0 access tokens; reuse the returned `*auth.Credentials` across requests so the built-in token cache is preserved.
- `httptransport.NewClient` uses `auth.NewCachedTokenProvider` for caching and does not automatically retry HTTP 401 responses; on HTTP 401, force-refresh credentials (for example by recreating ADC credentials or invoking the underlying refresh provider and replacing the cache) and retry once.
- For external tokens, wrap a custom `auth.TokenProvider` in `auth.NewCachedTokenProvider` to invoke refresh callbacks on expiry, and check `token.IsValid()` on static tokens with no refresh callback so expired tokens return an error locally before sending an HTTP request.
*/
package credentials
