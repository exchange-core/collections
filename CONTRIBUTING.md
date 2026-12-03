# Contributing

Exchange Collections is an open-source project and contributions are welcome!

The requirements and the build: [README](README.md#requirements).

## Documentation

The [README](README.md) is the entry point: the modules, the installation and a table of the collections. The
collections themselves are described in `docs/`, a file per family (hashtables, records, queues, ...), a section
per class: an example, the features, the cost of the operations, measurements and notes. A new collection gets a
section in the file of its family and a row in the table of the README.

## Testing

Unit tests, including property-based tests and an oracle that compares ART against `TreeMap`:

```bash
mvn test
```

Long-running randomized stress tests (`tests-stress`) and latency / throughput benchmarks
(`tests-perf`) live in separate modules and are left out of a plain build — run them with their
profiles (`-Dtest=<class>` for one class of benchmarks):

```bash
mvn -Pstress -pl tests-stress -am test
```

```bash
mvn -Pbenchmarks -pl tests-perf -am test
```

Benchmarks are latency-sensitive: run them on an idle machine, ideally with CPU isolation — the
measuring threads pin themselves to the isolated CPUs through [`collections-affinity`](docs/affinity.md).
How the numbers in the docs were measured, and how to run one benchmark or JMH: [benchmarks](docs/benchmarks.md).

The API of the published modules against the last release ([japicmp](https://github.com/siom79/japicmp)):
a binary or source incompatible change fails the build unless it is listed in the excludes of the
`api-check` profile; the report goes to `target/japicmp`.

```bash
mvn -Papi-check -DskipTests verify
```

A release publishes only the modules that changed: `release:prepare` moves the versions of all modules and
tests all of them, `release:perform` deploys the ones named in `release.modules` (all of them if it is empty),
with the parent pom:

```bash
mvn release:prepare -DreleaseVersion=0.9.1 -DdevelopmentVersion=0.10.0-SNAPSHOT
mvn release:perform -Drelease.modules="-pl collections -am"
```

After it, the `api.baseline.version` of each published module is the new release.

0.9.0 is the release that renames `collections-core` to `collections`. It has to publish
`collections-orderbook` and `collections-ledger` too - their 0.8.0 depend on the old name - and
`collections-core-relocation`, the POM that sends the old name to the new one:

```bash
mvn release:prepare -DreleaseVersion=0.9.0 -DdevelopmentVersion=0.10.0-SNAPSHOT
mvn release:perform -Drelease.modules="-pl collections,collections-core-relocation,collections-orderbook,collections-ledger -am"
```

After 0.9.0 the module `collections-core-relocation` and the `api.baseline.artifactId` of `collections` are
to be removed.

The javadoc is strict: a broken reference or bad HTML fails the build.
