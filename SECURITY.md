# Security Policy

## Supported versions

AirAgent is pre-1.0. Security fixes are provided for the latest published minor
release only; older releases are not maintained.

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub:

1. Open the repository's **Security** tab.
2. Select **Report a vulnerability**.
3. Provide a description, the affected component and version, reproduction steps,
   and the impact you believe is possible.

Do not open a public issue, discussion, or pull request for an unfixed
vulnerability. If private reporting is unavailable, contact a maintainer directly
through GitHub.

We aim to acknowledge reports within two business days and will keep you informed
while we investigate and prepare a fix. Please allow us reasonable time to release a
fix before public disclosure.

## Scope

Reports that are in scope include, for example:

- authentication or authorization bypasses;
- remote code execution, command injection, or unsafe deserialization;
- server-side request forgery or exposure of credentials;
- cross-site scripting or other vulnerabilities in the web frontend;
- denial of service that is cheap to trigger.

The following are generally out of scope: findings that require a compromised host
or credentials, missing security headers without a demonstrated impact, and reports
about third-party services outside this repository. When in doubt, report privately
and we will help determine scope.

## Safe harbor

We will not pursue legal action against researchers who act in good faith, avoid
privacy violations, avoid degrading service for others, and give us reasonable time
to respond before public disclosure.

## Supply chain

The project builds release artifacts from public source tags only. Dependency and
license checks run in public CI. Do not report suspected leaked credentials in a
public issue; follow the private channel above.
