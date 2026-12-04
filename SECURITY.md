# Security policy

## Supported releases

Use the latest supported release of msdev-kit, and review the release notes
before upgrading. Security fixes may reject unsafe behavior. Existing explicit
service-principal client-secret authentication remains supported during the
migration to secretless unattended authentication; no removal date is set.
See the authentication migration guidance in README.md.

## Reporting a vulnerability

Do not open a public issue or paste access tokens, credentials, tenant details,
customer data or exploit instructions in a public pull request.

Use the repository's **Security** tab and **Report a vulnerability** if private
vulnerability reporting is available. Otherwise contact the maintainer
privately at the contact address listed in the package metadata. Send a
sanitized description, affected release, reproduction conditions, and impact.
Avoid transmitting actual secrets or personal data.

## Security boundaries

Microsoft Entra ID and the target Microsoft services control token issuance and
authorization. Use scoped credentials, certificate verification and least
privilege. Prefer OIDC workload federation or managed identity for automation.
Never disable TLS validation or persist OAuth tokens in plaintext.

The maintainers will assess reported issues, coordinate remediation and
disclosure, and document affected versions and mitigation when appropriate.
