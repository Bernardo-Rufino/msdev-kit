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

- Introduce a backward-compatible explicit Azure Identity TokenCredential injection option, retaining existing client-secret and interactive constructors. Evaluate AzureCliCredential after azure/login OIDC on CI; WorkloadIdentityCredential where a supported token-file environment exists; managed identity on supported Azure hosts. Avoid silent fallback from a failed workload identity to interactive authentication or a stored secret. Reject incomplete explicit service principal configuration; document account/tenant selection.
- Preserve separate audiences and delegated-only operations (including documented Dataflow Gen2 refresh constraints). Test correct scopes, token expiry/refresh and rejection of wrong audience/account. Consider a refreshable credential/provider interface for wrappers that currently receive a static string; never log tokens, assertions or secrets.
- Document GitHub Actions federation with immutable owner and repository numeric IDs in the subject, e.g. `repo:OWNER@OWNER_ID/REPO@REPO_ID:ref:refs/heads/main` or the exact protected environment subject. Explicitly opt in for older repositories when necessary. Use issuer https://token.actions.githubusercontent.com and audience api://AzureADTokenExchange for Entra. Scope to each approved branch/environment; grant id-token: write only to the job needing it and least-privilege API roles. Add exact immutable federated credentials before switching the GitHub subject, verify permitted and denied workflows, then remove obsolete credentials and client secrets after approval. Do not share a principal across unrelated workloads. OIDC removes static credentials, not quantum-vulnerable provider signatures.
- Retain secure OS token caching and explicit opt-in to unencrypted cache; document risk and prohibit plaintext cache in CI. Verify record isolation and permissions on supported OSs; provide safe cache invalidation guidance.

## P1 — transport and package supply chain

- Inventory destinations and TLS libraries per supported OS/Python version, including native SQL/ODBC and Kusto clients, proxies and trust stores. Verify TLS certificate and hostname validation; reject insecure HTTP or verification bypass for authenticated requests. Record actual TLS version, negotiated group and certificate signature where observable using approved synthetic/test endpoints; TLS 1.3 alone is not proof of PQC. Prefer supported hybrid X25519/ML-KEM negotiation when both endpoints support it; do not force unsupported settings or break callers. Track Microsoft endpoint support independently.
- Keep current PyPI Trusted Publishing approach; verify publisher binding to repository, workflow and protected pypi environment, required approvals and generated attestations. Check PyPI support for immutable GitHub identity separately from Entra; do not assume it accepts the Entra subject format or change the release identity without an end-to-end provider compatibility check. Pin third-party and first-party Actions to verified full commit SHAs; constrain job permissions and protect release workflow changes. Review transitive dependencies, build inputs, SBOM, vulnerability scanning, reproducible builds and artifact provenance. Do not introduce a long-lived PyPI API token.
- Inventory any JWT parsing/validation and native database connection code in follow-up; distinguish provider-managed signatures from package-owned signing; never accept unverified JWT claims as authorization. Document TLS and storage responsibilities of consuming applications.

## P2 — test, rollout and rollback

- Mock token acquisition for each credential type and scope, failure without fallback, tenant/user isolation, expiry, and cache persistence. Run unit tests excluding live integration; validate package build and compile across supported Python/OS combinations. Use synthetic accounts and non-production workspaces for optional integration tests; no real data or credentials in public reports.
- Test immutable federation in a separate protected test environment, including wrong repository/ref/environment denial; test PyPI compatibility without publishing a production version. Establish an approved recovery path before removing previous trust; do not restore weak TLS or expose retired secrets as a rollback. Revert application changes if needed, preserve approved credentials until migration acceptance, and revoke stale grants afterward.
- Track endpoint/provider PQC roadmaps and update the inventory with dated evidence. Record residual risk and distinguish verified from planned controls. No production probe, package release, credential change or runtime test was performed for this documentation review.

## References

- NIST FIPS 203/204/205: https://csrc.nist.gov/News/2024/postquantum-cryptography-fips-approved/
- GitHub immutable OIDC subjects: https://docs.github.com/en/actions/reference/security/oidc
- Entra immutable migration: https://learn.microsoft.com/entra/workload-id/workload-identities-github-immutable-subjects
- Azure Identity: https://learn.microsoft.com/en-us/python/api/overview/azure/identity-readme
- PyPI Trusted Publishing: https://docs.pypi.org/trusted-publishers/
- PyPI attestations: https://docs.pypi.org/attestations/producing-attestations/
