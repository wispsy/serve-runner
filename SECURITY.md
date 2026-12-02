# Security reporting

Report suspected vulnerabilities privately to the repository maintainers through GitHub's **Security → Report a vulnerability** when private reporting is available. If it is unavailable, use a maintainer's private contact route listed on the repository owner's GitHub profile and request a confidential reporting channel. Do not include exploit details, credentials, private data or a working payload in a public issue. No monitored response-time or support SLA is promised.

Include affected package/source versions, platform/Python, a minimal reproduction and the relevant authentication, transport and deployment boundary. Share sensitive reproduction material only after a private channel is established. Maintainers assess impact, agree on disclosure timing and publish corrective release/advisory and migration notes when appropriate.

Before a stable publication, support is tied to the explicitly qualified source revision. After stable publication, security fixes target the latest stable minor in the current major line; older versions have no promised backports. Use the [compatibility policy](docs/stability.md) and review the [security boundaries](docs/stability.md) when deciding whether a deployment is affected.
