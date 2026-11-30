# Security Policy

## Supported versions

TemporalStore is pre-1.0. Security fixes target the latest `main` and the most recent
published `0.x` release.

## Reporting a vulnerability

Please report suspected vulnerabilities **privately** via GitHub Security Advisories
— use **"Report a vulnerability"** on the Security tab of
<https://github.com/matrixarkai/TemporalStore/security/advisories/new> — rather than
opening a public issue or pull request.

Include, if possible:

- a description of the issue and its impact,
- the affected version or commit,
- steps to reproduce or a proof of concept.

We aim to acknowledge reports within a few business days and will coordinate a fix
and a disclosure timeline with you.

## Scope

Because TemporalStore is a storage engine that acknowledges writes and recovers its
state after a restart, **defects in durability or in recovery are treated as security
issues, not merely bugs**. Examples:

- a write acknowledged and then lost after a crash or restart;
- a read that returns bytes other than the ones written for that key;
- recovery that reports success while it silently drops acknowledged data;
- a background maintenance step (compaction, garbage collection, expiry or eviction)
  that removes data it was not meant to remove.

Defects in a deployment's own operating decisions are out of scope. A configuration
this project ships as a **default** is in scope: if a default is unsafe, the default
is the bug.
