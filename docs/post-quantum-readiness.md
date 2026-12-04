# Post-quantum cryptography readiness

Status: proposed, documentation only. Baseline: repository main, package 0.2.4. This is a preparedness assessment for a hypothetical future cryptographically relevant quantum computer, not evidence of an incident or a claim that RSA/ECC have already been broken at scale.

## Inventory and responsibilities

| Boundary | Observed implementation | Risk and owner |
| --- | --- | --- |
| Microsoft Entra token acquisition | `msdev_kit/auth.py`: Azure Identity ClientSecretCredential or InteractiveBrowserCredential | Provider-managed token signatures and OAuth TLS; do not replace algorithms unilaterally. |
| API calls | Fabric, Power BI, Graph, SharePoint and Azure scopes; Fabric wrappers receive raw access tokens, Graph/SharePoint receive Auth | Captured traffic and bearer-token exposure; Microsoft controls server TLS and token validation. |
| Local interactive cache | OS-backed TokenCachePersistenceOptions; unencrypted storage explicitly opt-in; tenant/account SHA-256 cache key; private record files | Keep encrypted storage default; SHA-256 is not the RSA/ECC problem. Validate OS-specific permissions and cache behavior. |
| Runtime/dependencies | Python >=3.10; requests, azure-identity, pyjwt, pyodbc, sqlalchemy, azure-kusto-data in pyproject.toml | Inventory actual Python/OpenSSL, native ODBC and Kusto transport stacks; library versions alone do not prove negotiated PQC. |
| Release | .github/workflows/publish.yml: PyPI OIDC publish job with id-token: write, pypi environment; version-tagged Actions | Provider-managed signing/federation and supply-chain risk; verify actual trusted publisher settings and attestations. |

Prioritize confidentiality of long-lived API responses and exports (harvest now, decrypt later). Separate hybrid key exchange (ML-KEM) from post-quantum signatures (ML-DSA/SLH-DSA). A hybrid TLS handshake does not make Entra JWTs or package signatures quantum-safe. Do not add custom crypto or disable certificate verification.

## P0 — authentication and crypto-agility

- Introduce an explicit Azure Identity TokenCredential contract. Preserve valid explicit SPN and interactive modes; introduce staged deprecation of client-secret use in unattended workloads as specified below. Evaluate AzureCliCredential after azure/login OIDC on CI; WorkloadIdentityCredential where a supported token-file environment exists; managed identity on supported Azure hosts. Avoid silent fallback from a failed workload identity to interactive authentication or a stored secret. Reject incomplete explicit service principal configuration; document account/tenant selection.
- Preserve separate audiences and delegated-only operations (including documented Dataflow Gen2 refresh constraints). Test correct scopes, token expiry/refresh and rejection of wrong audience/account. Consider a refreshable credential/provider interface for wrappers that currently receive a static string; never log tokens, assertions or secrets.
- Document GitHub Actions federation with immutable owner and repository numeric IDs in the subject, e.g. `repo:OWNER@OWNER_ID/REPO@REPO_ID:ref:refs/heads/main` or the exact protected environment subject. Explicitly opt in for older repositories when necessary. Use issuer https://token.actions.githubusercontent.com and audience api://AzureADTokenExchange for Entra. Scope to each approved branch/environment; grant id-token: write only to the job needing it and least-privilege API roles. Add exact immutable federated credentials before switching the GitHub subject, verify permitted and denied workflows, then remove obsolete credentials and client secrets after approval. Do not share a principal across unrelated workloads. OIDC removes static credentials, not quantum-vulnerable provider signatures.
- Require secure OS token caching or in-memory caching; remove the opt-in to unencrypted cache everywhere. Verify record isolation and permissions on supported OSs; provide safe cache invalidation guidance.

## P1 — transport and package supply chain

- Inventory destinations and TLS libraries per supported OS/Python version, including native SQL/ODBC and Kusto clients, proxies and trust stores. Verify TLS certificate and hostname validation; reject insecure HTTP or verification bypass for authenticated requests. Record actual TLS version, negotiated group and certificate signature where observable using approved synthetic/test endpoints; TLS 1.3 alone is not proof of PQC. Prefer supported hybrid X25519/ML-KEM negotiation when both endpoints support it; do not force unsupported settings; compatibility must not override security. Track Microsoft endpoint support independently.
- Keep current PyPI Trusted Publishing approach; verify publisher binding to repository, workflow and protected pypi environment, required approvals and generated attestations. Check PyPI support for immutable GitHub identity separately from Entra; do not assume it accepts the Entra subject format or change the release identity without an end-to-end provider compatibility check. Pin third-party and first-party Actions to verified full commit SHAs; constrain job permissions and protect release workflow changes. Review transitive dependencies, build inputs, SBOM, vulnerability scanning, reproducible builds and artifact provenance. Do not introduce a long-lived PyPI API token.
- Inventory any JWT parsing/validation and native database connection code in follow-up; distinguish provider-managed signatures from package-owned signing; never accept unverified JWT claims as authorization. Document TLS and storage responsibilities of consuming applications.

## P2 — test, rollout and rollback

- Mock token acquisition for each credential type and scope, failure without fallback, tenant/user isolation, expiry, and cache persistence. Run unit tests excluding live integration; validate package build and compile across supported Python/OS combinations. Use synthetic accounts and non-production workspaces for optional integration tests; no real data or credentials in public reports.
- Test immutable federation in a separate protected test environment, including wrong repository/ref/environment denial; test PyPI compatibility without publishing a production version. Establish an approved recovery path before removing previous trust; do not restore weak TLS or expose retired secrets as a rollback. Revert application changes if needed, preserve approved credentials until migration acceptance, and revoke stale grants afterward.
- Track endpoint/provider PQC roadmaps and update the inventory with dated evidence. Record residual risk and distinguish verified from planned controls. No production probe, package release, credential change or runtime test was performed for this documentation review.

## Public package security-first release policy (2026-12-04)

The maintainer prioritizes security while preserving valid explicit SPN authentication in local and cloud contexts during a staged migration. Breaking changes remain permissible for insecure behavior, not as an immediate removal of existing valid client-secret integrations. Consumers must upgrade to a supported secure version. Choose and document a deliberate version increment and migration guide, rather than silently shipping a breaking security change as an automatic patch. No publication or runtime change is authorized by this design review.

### P0 — explicit authentication and secure transport

- Replace implicit credential selection with an explicit credential/mode contract (delegated interactive, workload federation, managed identity, or intentionally configured service principal where required). Reject partial or ambiguous configuration instead of silently initiating a different authentication flow. Require explicit tenant and account/client selection as appropriate; ensure interactive mode actually passes the selected tenant to Azure Identity. Prefer workload federation over client secrets for automation; no implicit fallback, no secret persistence on disk or unnecessary public exposure of credential attributes.
- Remove the plaintext token cache option, including tests and documentation that permit it. If OS-backed encryption is unavailable, use in-memory caching or fail closed with actionable guidance, never plaintext persistence. Validate authentication record tenant/account and stable identity where supplied by the SDK, not username alone; isolate records by tenant, account, client and authority. Review filesystem ownership, permissions, symlink handling and platform-specific protection. Provide explicit cache invalidation/migration without silently reusing old insecure records; advise users to revoke exposed credentials if applicable.
- Prefer refreshable Azure TokenCredential-based clients over raw static bearer strings; remove legacy token interfaces if needed. Keep service-specific scopes and delegated-only Fabric operations, and do not decode opaque access tokens as trusted identity; Microsoft APIs validate their own access tokens. Test expiry, refresh, tenant selection, incorrect scopes, and rejection of insecure configuration.
- Harden shared HTTP transport and all authenticated call sites: HTTPS only; validate certificate/hostname; reject insecure verification overrides, enforce appropriate service-origin boundaries and redirect handling (never forward tokens to an unapproved origin), set finite connection/read timeouts, cap retry behavior and redact authorization headers, tokens and sensitive URLs from exceptions/logs. Audit dynamic Graph/SharePoint links and native ODBC/Kusto transports; test with mocks and synthetic inputs. Do not implement custom cryptography.

### Practical authentication examples: local SPN versus federated workloads

Retain explicit local service principal authentication using tenant ID, client ID and client secret when the caller intentionally needs application identity (e.g. local Fabric/Power BI testing). A local computer does not become a trusted OIDC issuer merely by installing this package. Federation is an additional authentication method, not a mandatory replacement for all local SPNs. Keep the existing three-argument constructor and keyword arguments for valid explicit SPN use, including cloud/CI during migration; require all three nonempty values, reject partial configuration, and never silently select interactive auth. Read secrets from an approved secret store or injected environment rather than hard-coding them, keep them out of logs and source control, scope permissions and rotate them.

Existing local usage (retain secure semantics):

```python
import os

from msdev_kit.auth import Auth

auth = Auth(
    tenant_id=os.environ['AZURE_TENANT_ID'],
    client_id=os.environ['AZURE_CLIENT_ID'],
    client_secret=os.environ['AZURE_CLIENT_SECRET'],
)
token = auth.get_token('fabric')
```

Proposed API (illustrative, not implemented): accept an explicit Azure Identity TokenCredential for clients. For GitHub Actions, first configure the Entra federated credential for the exact immutable GitHub repository/owner subject and approved ref/environment; use azure/login with OIDC and job-level id-token: write. Then use the authenticated Azure CLI identity without a stored client secret:

```python
from azure.identity import AzureCliCredential
from msdev_kit.auth import Auth

auth = Auth(credential=AzureCliCredential())
token = auth.get_token('fabric')
```

Validate that the CLI session is the intended service principal and tenant, use an explicit tenant where supported, isolate CI runners/CLI state, and test required API scopes. In a local terminal, the same proposed AzureCliCredential route can use an existing interactive az login, but that is a delegated user identity unless the CLI itself was logged in as a service principal. Do not confuse the two or assume identical permissions. An alternative explicit interactive browser flow remains necessary for delegated-only operations; no mandatory SPN secret for user-only authentication. Managed identity and WorkloadIdentityCredential are separate options only in supported hosting/token-file environments. The package must not generate an arbitrary GitHub OIDC assertion itself or silently fall back to another identity.

Microsoft references: https://learn.microsoft.com/en-us/azure/developer/python/sdk/authentication/local-development-service-principal and https://learn.microsoft.com/en-us/python/api/azure-identity/azure.identity.azureclicredential.

### SPN compatibility and staged deprecation in automation (maintainer decision, 2026-12-04)

The latest maintainer decision supersedes the earlier general permission to break authentication compatibility: preserve the existing explicit ClientSecretCredential/SPN constructor (tenant ID, client ID, client secret) for local, cloud and CI/CD consumers during a communicated migration period. Do not require an immediate migration to OIDC or managed identity, and do not intentionally break existing valid SPN integrations. Client secrets are supported Microsoft credentials, but long-lived shared secrets carry greater exposure and rotation risk than short-lived federation. Keep secure local SPN use supported; deprecate secret-based unattended cloud/CI authentication first, not SPNs themselves (a federated workload can still authenticate as the same SPN).

- First release: add explicit Azure TokenCredential injection, federated and managed identity examples, retain existing valid SPN initialization and secure delegated flows. Emit a visible, actionable, dedicated Python warning when a Client Secret is used in a detected or explicitly declared CI/CD or unattended cloud context; e.g. a custom FutureWarning subclass, once per credential instance or call site, without secret values, token material or account identifiers. Test default warning visibility, configurable strict mode for teams, and absence of misleading warnings for supported local use. Do not change a caller's identity silently or fail a valid legacy integration solely because it receives a warning.
- Context detection: use documented explicit execution-context configuration and well-known CI/provider indicators (e.g. GITHUB_ACTIONS, TF_BUILD, CI); do not treat presence of AZURE_CLIENT_SECRET alone as proof of CI, assume all Azure execution is detectable, or use heuristics as a security boundary. For uncertain contexts document limitations and encourage explicit declaration. Keep warnings sanitized and avoid per-request log flooding. A strict policy may reject deprecated authentication only when explicitly enabled during the transition.
- Warning example: "Client-secret authentication in CI/CD or unattended cloud workloads is deprecated and will be removed in a future release. Migrate to Microsoft Entra workload identity federation (OIDC with immutable repository/owner IDs where supported) or managed identity on supported Azure hosts. See the migration guide." The exact warning class, API and wording are proposed, not implemented.
- Publish a migration guide, release notes and a compatibility/deprecation schedule with the first warning release. A proposed minimum migration window is 90 days from that release; the actual end date and removal version require maintainer approval, adequate notice, and verified replacement support. Do not imply a removal date has been approved. Reassess workloads with no supported federation/managed identity option before enforcement. No automatic cutoff based on calendar alone; removal or default rejection must be a separately approved release. Continue to document local SPN credentials and rotation.
- For GitHub Actions federation, require immutable numeric owner/repository IDs in the Entra federated subject, exact approved branch/environment, issuer and audience; verify provider support and opt-in where required. Azure managed identity is recommended on supported Azure resources; other cloud platforms need their own supported federation trust. No arbitrary OIDC token generation or assumption of GitHub-specific claims on every platform.
- Compatibility covers intentionally selected legitimate authentication modes, not insecure behavior: reject partial credentials, do not silently fall back, eliminate plaintext token persistence, and enforce certificate verification. These remain security requirements; warn or communicate any necessary breaking changes separately. Test existing three-argument and keyword SPN usage locally and in simulated CI/cloud, warning behavior, OIDC/managed identity paths, delegated operations, and explicit opt-in enforcement. No live credentials or package publication in this design PR.

### P0 — release gate for a public package

- Require a complete non-integration test suite before release, including root-level HTTP tests, not only selected service directories. The current Collaboration workflow runs only tests/fabric, tests/graph and tests/sharepoint on Python 3.13; run the whole suite with a supported Python/OS matrix and install declared test dependencies. Resolve and test the actual minimum supported Python version against dependencies. Keep live integration tests explicitly separate with no consumer or corporate secrets.
- The publish workflow currently triggers on qualifying pushes to main and manual dispatch, builds a package and publishes using PyPI Trusted Publishing. Make publication depend explicitly on successful build, security scans and regression tests for the exact source and distribution artifact; verify release/tag provenance and checksum/attestation, require an approved protected ref/environment, serialize publication and prevent automatic release of an unreviewed breaking change. No long-lived PyPI token. Verify repository rules and PyPI publisher/environment settings before rollout; do not assume they are configured.
- Use job-specific minimum GitHub permissions (read-only for untrusted PR build/test, avoid persisting checkout credentials); isolate any PR reporting from executing contributor code with write access, sanitize output. Pin all Actions to verified full commit SHAs. Keep Dependabot (already configured for pip and GitHub Actions); add dependency review/audit, secret scanning and Python static security checks as required gates, with no paid services assumed. Pin or constrain build tool dependencies and retain SBOM/provenance. Check findings against actual resolved versions, not just declared bounds.
- Add SECURITY.md with supported release policy and private vulnerability reporting (verify GitHub private reporting is enabled before advertising it); publish migration and security release notes without credentials or exploit details. If a confirmed vulnerability requires an advisory or yanking a release, assess impact, coordinate disclosure and obtain maintainer approval. Do not promise that all previous versions are safe or that yanking upgrades existing installations.

Acceptance: all positive and negative auth, transport and release-gate tests pass; no insecure compatibility mode; no consumer secrets in the package release CI; legacy consumer SPN compatibility and deprecation warnings verified; reviewed version/migration instructions; maintainer approval before any merge triggering PyPI publication. The public release must remain separate from this documentation PR. Implementation tracking: #64.

## References

- NIST FIPS 203/204/205: https://csrc.nist.gov/News/2024/postquantum-cryptography-fips-approved/
- GitHub immutable OIDC subjects: https://docs.github.com/en/actions/reference/security/oidc
- Entra immutable migration: https://learn.microsoft.com/entra/workload-id/workload-identities-github-immutable-subjects
- Azure Identity: https://learn.microsoft.com/en-us/python/api/overview/azure/identity-readme
- PyPI Trusted Publishing: https://docs.pypi.org/trusted-publishers/
- PyPI attestations: https://docs.pypi.org/attestations/producing-attestations/
