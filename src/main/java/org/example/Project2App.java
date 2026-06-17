package org.example;


import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.*;

import java.io.InputStream;
import java.time.Instant;
import java.util.*;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;
import org.example.model.*;
import org.apache.kafka.streams.kstream.WindowedSerdes;

import java.time.Duration;
import java.time.*;
import java.io.InputStream;

public class Project2App {

    private static String getWindSector(double degrees) {
        if (degrees >= 315 || degrees < 45) return "N";
        if (degrees >= 45 && degrees < 135) return "E";
        if (degrees >= 135 && degrees < 225) return "S";
        return "W"; // od 225 do 315
    }
    public static void main(String[] args) throws Exception{
        Properties props = new Properties();

        if (args.length < 1) {
            System.out.println("One parameter is required: config filename - format: /filename");
            System.exit(0);
        }
        String filename =  args[0];
        try(InputStream inputStream = Project2App.class.getResourceAsStream(filename)){
            if(inputStream != null){
                props.load(inputStream);
            }
        }
        Properties appProps = new Properties();
        appProps.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                org.apache.kafka.streams.errors.LogAndContinueExceptionHandler.class.getName());
        appProps.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, props.getProperty("kafka.bootstrap.servers"));
        appProps.put(StreamsConfig.APPLICATION_ID_CONFIG, props.getProperty("application.id"));
        appProps.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, props.getProperty("kafka.default.key.serde"));
        appProps.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, props.getProperty("kafka.default.value.serde"));
        appProps.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG,props.getProperty("processing.guarantee"));
        appProps.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG,props.getProperty("commit.interval.ms"));
        appProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,props.getProperty("auto.offset.reset.config"));


        final Serde<String> stringSerde = Serdes.String();
        final Serde<Long> longSerde = Serdes.Long();
        final Serde<Measure> eventSerde = new JsonPOJOSerde<>(Measure.class, false);
        final Serde<Station> stationSerde = new JsonPOJOSerde<>(Station.class, false);
        final Serde<Aggregator> aggregatorSerde = new JsonPOJOSerde<>(Aggregator.class,false);
        final Serde<FirstLevelResult> resultSerde = new JsonPOJOSerde<>(FirstLevelResult.class, false);
        final Serde<ResultEnriched> resultEnrichedSerde = new JsonPOJOSerde<>(ResultEnriched.class, false);
        final Serde<SecondLevelAggregate> secondAggregatorSerde = new JsonPOJOSerde<>(SecondLevelAggregate.class, false);
        final Serde<AlertRecord> alertRecordSerde = new JsonPOJOSerde<>(AlertRecord.class,false);
        final Serde<Norm> normSerde = new JsonPOJOSerde<>(Norm.class,false);
        final StreamsBuilder builder = new StreamsBuilder();


        long windowSizeMs = Long.parseLong(props.getProperty("window.size.minutes", "1"));
        long gracePeriodMs = Long.parseLong(props.getProperty("window.grace.minutes", "1"));

        MeasureTimestampExtractor myExtractor = new MeasureTimestampExtractor();

        GlobalKTable<String, Norm> norms = builder.globalTable(props.getProperty("dictionary.topic.norms"),
                Consumed.with(Serdes.String(), normSerde));

        GlobalKTable<String, Station> stationsTable = builder.globalTable(props.getProperty("dictionary.topic.station"),
                Consumed.with(Serdes.String(), stationSerde));

        KStream<String, Measure> measures = builder.stream(props.getProperty("kafka.topic.powietrze"),
                Consumed.with(Serdes.String(),eventSerde).withTimestampExtractor(myExtractor)
        ).peek((key, value) -> System.out.println("Pobrano z Kafki -> Klucz: " + key + ", Wartość: " + value));;

        KStream<String, StationMeasure> joinedData = measures.join(
                stationsTable,
                (measureKey, measureValue) -> measureValue.getStationId(), // Szukamy stacji po ID z pomiaru
                (measure, station) -> new StationMeasure(station, measure) // Łączymy w nowy obiekt
        );

        Duration windowSize = Duration.ofMinutes(windowSizeMs);
        Duration gracePeriod = Duration.ofMinutes(gracePeriodMs);


        TimeWindows minuteWindow = TimeWindows.ofSizeAndGrace(windowSize,gracePeriod);


        KStream<String, AlertRecord> instantAlerts = measures.join(
                        norms,
                        (streamKey, measureValue) -> props.getProperty("threshold.very.unhealthy"),
                        (measure, norm) -> {
                            if (norm != null && measure.getPm25() >= norm.getMin()) {
                                return new AlertRecord("INSTANT", measure.getStationId(), measure.getTimestamp(), measure.getPm25());
                            }
                            return null;
                        },
                        Named.as(props.getProperty("dynamic.norm.join"))
                )
                .filter((key, alertRecord) -> alertRecord != null);
        instantAlerts.to(props.getProperty("alert.smog"), Produced.with(Serdes.String(), alertRecordSerde));

        long countAlertWindow = Long.parseLong(props.getProperty("counter.alert.window"));
        Duration windowSizeAlert = Duration.ofMinutes(countAlertWindow);
        SlidingWindows slidingWindow = SlidingWindows.ofTimeDifferenceAndGrace(windowSizeAlert, gracePeriod);

        KStream<String, AlertRecord> counterAlerts = measures.join(
                        norms,
                        (streamKey, measureValue) -> props.getProperty("threshold.unhealthy"),
                        (measure, norm) -> {
                            if (norm != null && measure.getPm25() >= norm.getMin()) {
                                return new AlertRecord("", measure.getStationId(), measure.getTimestamp(), measure.getPm25());
                            }
                            return null;
                        },
                        Named.as(props.getProperty("dynamic.norm.2nd.join"))
                )
                .filter((key, alertRecord) -> alertRecord != null)
                .groupByKey(Grouped.with(Serdes.String(), alertRecordSerde))
                .windowedBy(slidingWindow)
                .aggregate(
                        () -> 0L, // Inicjalizacja licznika
                        (key, measure, count) -> count + 1, // Krok agregacji
                        Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(props.getProperty("counter.pm25"))
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Long())
                )
                .toStream()
                .filter((windowedKey, count) -> count >= 3)
                .map((windowedKey, count) -> {
                    String stationId = windowedKey.key();
                    Instant windowStart = Instant.ofEpochMilli(windowedKey.window().start());

                    AlertRecord alert = new AlertRecord("COUNTER", stationId, windowStart, count);
                    return KeyValue.pair(stationId, alert);
                });

        counterAlerts.to(props.getProperty("alert.smog"), Produced.with(Serdes.String(), alertRecordSerde));


        KTable<Windowed<String>, Aggregator> aggregatedTable = measures
                .selectKey((key, value) -> key + "|" + getWindSector(value.getWindDirectionDeg()))
                .groupByKey()
                .windowedBy(minuteWindow)
                .aggregate(() -> new Aggregator(),
                        (key, value, aggregate) -> {
                            aggregate.add(value);
                            return aggregate;
                        },
                        Materialized.<String, Aggregator, WindowStore<Bytes, byte[]>>as(props.getProperty("aggregator.materialized.level1"))
                                .withKeySerde(Serdes.String())
                                .withValueSerde(aggregatorSerde)
                );
        KStream<String, FirstLevelResult> processedStream = aggregatedTable
                .toStream()
                .mapValues(Aggregator::result)
                .selectKey((windowedKey, value) -> windowedKey.window().start() + "_" + windowedKey.key());

        processedStream.to(props.getProperty("kafka.topic.partial"), Produced.with(Serdes.String(), resultSerde));


        KStream<String, FirstLevelResult> suppressedStream = aggregatedTable
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded())) // Czeka na zamkniecie okna
                .toStream()
                .mapValues(Aggregator::result)
                .selectKey((windowedKey, value) -> windowedKey.window().start() + "_" + windowedKey.key());



        suppressedStream
                .leftJoin(stationsTable,
                    (key,value)->key.split("_")[1].split("\\|")[0],
                    (firstLevelResult, station) -> new ResultEnriched(
                            firstLevelResult,
                            station != null ? station.getDistrict() : "UNKNOWN",
                            station != null ? station.getStationType() : "UNKNOWN"
                    )
                )
                .groupBy( //przetwaranie poziomu 2
                        (key, value) -> {
                            String[] parts = key.split("_");
                            long startMillis = Long.parseLong(parts[0]);
                            LocalDate day = Instant.ofEpochMilli(startMillis)
                                    .atZone(ZoneId.systemDefault())
                                    .toLocalDate();
                            String windSector = parts[1].split("\\|")[1];
                            return day + "_" + value.getStationType() + "|" + windSector;
                        },
                        Grouped.with(
                                Serdes.String(),
                                resultEnrichedSerde
                        )
                )
                .aggregate(()->new SecondLevelAggregate(),
                        (key,value,
                         aggregate)->{
                                aggregate.add(key,value);
                                return aggregate;
                                },
                        Materialized.<String, SecondLevelAggregate, KeyValueStore<Bytes, byte[]>>as(
                                        props.getProperty("aggregator.materialized.level2")
                                )
                                .withKeySerde(Serdes.String())
                                .withValueSerde(secondAggregatorSerde)
                        ).toStream()
                .mapValues(SecondLevelAggregate::result)
                .to(props.getProperty("kafka.topic.output"), Produced.with(Serdes.String(), new JsonPOJOSerde<>(FinalResult.class, true)));


        KafkaStreams streams = new KafkaStreams(builder.build(), appProps);

        final java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread("streams-shutdown-hook") {
            @Override
            public void run() {
                streams.close();
                latch.countDown();
            }
        });

        try {
            streams.start();
            System.out.println("Aplikacja Kafka Streams została uruchomiona. Naciśnij Ctrl+C, aby zakończyć.");

            latch.await();
        } catch (Throwable e) {
            System.exit(1);
        }
        System.exit(0);
    }
}