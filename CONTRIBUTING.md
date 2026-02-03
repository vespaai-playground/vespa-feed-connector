# Contributing

Thanks for your interest in improving vespa-feed-connector.

## Ground rules

- Keep changes focused and small when possible.
- Prefer adding tests for behavior changes or bug fixes.
- Avoid breaking `core`/`spark` public APIs unless discussed.
- If you add a new connector module, include a matching `<connector>-client-example`
  module with wiring/config examples.

## Development

Requirements:
- JDK 17+ (tests run on 17/21).
- Maven 3.x.

Common commands:

```bash
# Core tests
mvn -pl core test

# Spark tests
mvn -pl spark test

# Spark client example tests
mvn -pl spark-client-example test

# Local E2E (no Vespa)
mvn -pl spark-client-example -Pe2e verify

# Stress tests (core)
mvn -pl core -Pstress test
```

## Pull requests

- Include a short rationale in the PR description.
- Update docs when user-facing behavior changes.
- If you add new config keys or policies, document them in README.

## Reporting issues

Please include:
- Reproduction steps
- Expected vs actual behavior
- Logs and stack traces
- Environment (JDK, Spark, Vespa feed client versions)
