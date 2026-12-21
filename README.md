# camel-reproducers

Minimal, self-contained reproducers for Apache Camel behaviours. One module per
report, named after the symptom. Each module builds against a configurable Camel
version so the same code can be run across a version matrix.

## Modules

| Module | Behaviour | Issue |
|---|---|---|
| [`kafka-default-partition-assignor`](kafka-default-partition-assignor) | Camel 4.24.0 stopped pinning the consumer `partition.assignment.strategy`, so the kafka-clients default `[RangeAssignor, CooperativeStickyAssignor]` now applies to a default consumer. | _link added after filing_ |

## kafka-default-partition-assignor

A default `KafkaConfiguration` consumer no longer pins
`partition.assignment.strategy=RangeAssignor`. Up to Camel 4.23.0 the property
was set explicitly; from 4.24.0 (CAMEL-27551) it is left unset, so the
kafka-clients default `[RangeAssignor, CooperativeStickyAssignor]` applies.

No broker is contacted. The consumer `Properties` come straight from
`KafkaConfiguration.createConsumerProperties()`, and the effective strategy is
resolved offline through `org.apache.kafka.clients.consumer.ConsumerConfig`.

### Run the matrix

```bash
# Last clean line: all green (4 run, 0 failures)
mvn clean test -pl kafka-default-partition-assignor -Dcamel.version=4.23.0

# Latest release / the behaviour change: 2 failures, 2 passes
mvn clean test -pl kafka-default-partition-assignor -Dcamel.version=4.24.0

# main (requires the Apache snapshots repo wired in the parent POM): 2 failures
mvn clean test -pl kafka-default-partition-assignor -Dcamel.version=4.25.0-SNAPSHOT
```

### Expected results

| Camel version | `defaultGroupProtocolIsClassic` | `explicitAssignorIsHonored` | `defaultConsumerPinsRangeAssignor` | `effectiveStrategyIsRangeAssignorOnly` |
|---|---|---|---|---|
| 4.23.0 | pass | pass | pass | pass |
| 4.24.0 | pass | pass | **fail** | **fail** |
| 4.25.0-SNAPSHOT | pass | pass | **fail** | **fail** |

The two control tests (`defaultGroupProtocolIsClassic`, `explicitAssignorIsHonored`)
pass on every version, so a failure is the default-value change and not a broken
test setup.

### Symptom on 4.24.0 / 4.25.0-SNAPSHOT

```
defaultConsumerPinsRangeAssignor
  expected: <org.apache.kafka.clients.consumer.RangeAssignor> but was: <null>

effectiveStrategyIsRangeAssignorOnly
  expected: <[org.apache.kafka.clients.consumer.RangeAssignor]>
   but was: <[org.apache.kafka.clients.consumer.RangeAssignor,
              org.apache.kafka.clients.consumer.CooperativeStickyAssignor]>
```

### Environment

| | Version |
|---|---|
| Camel | 4.23.0 (clean), 4.24.0 (change), 4.25.0-SNAPSHOT / main @ `1dbdef6e4` (2026-12-26) |
| kafka-clients (transitive) | 4.4.0 |
| JDK | 25.0.5.1 (Temurin) |
| Maven | 3.9.11 |

## License

Apache License 2.0. See [LICENSE](LICENSE).
