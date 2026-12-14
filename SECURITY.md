# Security Policy

## Reporting a vulnerability

Report vulnerabilities privately through either channel:

- **Cube Core (this repository):** use [Report a vulnerability](https://github.com/cube-js/cube/security/advisories/new) on the repository's Security tab, or email security@cube.dev.
- **Cube Cloud:** email security@cube.dev.

Please do not open GitHub issues, pull requests, discussions or Slack threads about a vulnerability before a fix is released.

Include as much of the following as you can:

- the affected component and version or commit;
- steps to reproduce, or a proof of concept;
- the impact you observed, and what an attacker could achieve;
- your name or handle, if you would like to be credited.

## Supported versions

Security fixes for Cube Core are released in the latest release. Upgrade to the latest release to receive them.

## What happens next

- We acknowledge your report within 3 business days.
- We confirm whether the issue is a vulnerability, assess its severity and keep you updated until it is resolved.
- We fix confirmed vulnerabilities according to their severity and coordinate the disclosure date with you.
- Vulnerabilities in Cube Core are published as [GitHub Security Advisories](https://github.com/cube-js/cube/security/advisories) with a CVE assigned. Reporters are credited unless they ask not to be.

## Out of scope

We review every report, but the following do not qualify as vulnerabilities unless the report demonstrates a working attack with real impact on Cube or its users:

- email and DNS configuration of Cube's domains: SPF, DKIM, DMARC, MTA-STS, TLS-RPT, BIMI, DNSSEC and CAA records;
- missing HTTP security headers or cookie flags;
- clickjacking on pages with no sensitive action;
- software version or server banner disclosure;
- output of automated scanners with no demonstrated exploit;
- self-XSS, and CSRF on logout or on forms that change nothing sensitive;
- missing rate limits, brute force and denial of service;
- social engineering, phishing and physical attacks;
- issues in third-party services Cube uses; please report those to the vendor.

## Safe harbor

We will not pursue legal action against research that is done in good faith and within these guidelines:

- test only against your own deployment of Cube Core or your own Cube Cloud account;
- do not access, modify or keep data that does not belong to you;
- do not degrade the service for other users, for example through denial-of-service or high-volume automated testing;
- give us reasonable time to release a fix before you disclose the issue publicly.

## Rewards

Cube does not run a bug bounty program. A reward is considered case by case, and only for a report that demonstrates, against your own deployment or account, a vulnerability that gives access to critical data, such as unauthorized access to a connected data source.
