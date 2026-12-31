# Security policy

## Supported versions

Fixes go into the latest release of each module and come out as a new release; older versions do not get
backports.

| Module                                                         | Supported |
|----------------------------------------------------------------|-----------|
| `collections`, `collections-orderbook`, `collections-affinity` | 0.10.x    |
| `collections-ledger`                                           | 0.9.x     |

`collections-core` (0.6.0 - 0.8.1) is the old name of `collections`: move to `collections` 0.9.0 or later.

## Reporting a vulnerability

Please do not open a public issue for a security problem. Report it privately through GitHub instead:
[report a vulnerability](https://github.com/exchange-core/collections/security/advisories/new)
(Security tab of this repository, "Report a vulnerability").

A useful report names the module and version, the JDK, what goes wrong and, if possible, a short program
that shows it. The report stays private until a fixed release is on Maven Central; the advisory is then
published with credit to the reporter, unless they prefer otherwise.

## Scope

The library has no network or file I/O and no runtime dependencies. Relevant problems are, for example:

- a crash of the JVM, or memory read or written outside a structure, through the public API
  (`collections-affinity` calls the operating system through the Foreign Function and Memory API);
- a structure that returns another key's value, loses or duplicates entries, or leaks data between
  snapshots when used as documented;
- inputs that make an operation far slower than documented (for example keys chosen to collide in a hashtable).

Misuse outside the documented contract - such as sharing a single-threaded structure between threads - is a
bug report for the issue tracker, not a vulnerability.
