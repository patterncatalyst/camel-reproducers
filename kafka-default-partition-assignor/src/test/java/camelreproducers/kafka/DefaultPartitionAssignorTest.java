/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package camelreproducers.kafka;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.camel.component.kafka.KafkaConfiguration;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Reproduces the Camel 4.24.0 change (CAMEL-27551) that stopped pinning the
 * consumer {@code partition.assignment.strategy}.
 *
 * <p>No broker is contacted: the consumer Properties are built straight from
 * {@link KafkaConfiguration#createConsumerProperties()}, and the effective
 * strategy is resolved offline through {@link ConsumerConfig}.
 *
 * <p>Run across the matrix with:
 * <pre>
 *   mvn clean test -pl kafka-default-partition-assignor -Dcamel.version=4.23.0   # all green
 *   mvn clean test -pl kafka-default-partition-assignor -Dcamel.version=4.24.0   # 2 red, 2 green
 * </pre>
 */
class DefaultPartitionAssignorTest {

    private static final String RANGE_ASSIGNOR =
            "org.apache.kafka.clients.consumer.RangeAssignor";
    private static final String COOPERATIVE_STICKY =
            "org.apache.kafka.clients.consumer.CooperativeStickyAssignor";

    // ---- CONTROL: proves the default path is the one that pins the assignor ----

    /**
     * The default consumer uses the classic group protocol, which is the branch
     * that sets partition.assignment.strategy. Passes on every Camel version.
     */
    @Test
    void defaultGroupProtocolIsClassic() {
        assertEquals("classic", new KafkaConfiguration().getGroupProtocol());
    }

    /**
     * An explicitly configured assignor is always forwarded verbatim.
     * Passes on every Camel version; shows the test wiring is correct and the
     * failing cases below are the default-value change, not a broken setup.
     */
    @Test
    void explicitAssignorIsHonored() {
        KafkaConfiguration cfg = new KafkaConfiguration();
        cfg.setPartitionAssignor(RANGE_ASSIGNOR);

        Properties props = cfg.createConsumerProperties();

        assertEquals(RANGE_ASSIGNOR,
                props.getProperty(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG));
    }

    // ---- BUG: default no longer pins RangeAssignor (fails on 4.24.0+) ----

    /**
     * Camel &lt;= 4.23.0 pinned {@code partition.assignment.strategy=RangeAssignor}
     * for a default consumer. Camel 4.24.0 leaves the property unset.
     */
    @Test
    void defaultConsumerPinsRangeAssignor() {
        Properties props = new KafkaConfiguration().createConsumerProperties();

        assertEquals(RANGE_ASSIGNOR,
                props.getProperty(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG),
                "Camel no longer sets partition.assignment.strategy; the kafka-clients "
                        + "default now applies");
    }

    /**
     * The strategy the Kafka consumer will actually use. Camel &lt;= 4.23.0 yields
     * [RangeAssignor]; Camel 4.24.0 yields [RangeAssignor, CooperativeStickyAssignor]
     * because the property falls through to the kafka-clients default.
     */
    @Test
    void effectiveStrategyIsRangeAssignorOnly() {
        Properties props = new KafkaConfiguration().createConsumerProperties();

        // Minimum keys so ConsumerConfig validates offline. It fills defaults and
        // validates; it does not open a connection.
        Map<String, Object> raw = new HashMap<>();
        for (String name : props.stringPropertyNames()) {
            raw.put(name, props.getProperty(name));
        }
        raw.putIfAbsent(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        raw.putIfAbsent(ConsumerConfig.GROUP_ID_CONFIG, "reproducer");
        raw.putIfAbsent(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        raw.putIfAbsent(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");

        // getList returns parsed Strings when the property is set (<= 4.23.0) and the
        // default List<Class> when it is unset (4.24.0+), so normalize to class names.
        List<?> rawStrategies = new ConsumerConfig(raw)
                .getList(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG);
        List<String> strategies = rawStrategies.stream()
                .map(o -> o instanceof Class<?> c ? c.getName() : String.valueOf(o))
                .toList();

        assertEquals(List.of(RANGE_ASSIGNOR), strategies,
                "effective strategy now includes " + COOPERATIVE_STICKY + " by default");
    }
}
