package org.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.example.model.Norm;
import org.example.model.Station;

import java.io.InputStream;
import java.util.Properties;
import java.util.List;

public class DictionaryGenerator {
    public static void main(String[] args) throws Exception{
        Properties props = new Properties();
        if (args.length < 1) {
            System.out.println("One parameter is required: filename - format: /filename");
            System.exit(0);
        }


        String filename =  args[0];
        try(InputStream inputStream = DictionaryGenerator.class.getResourceAsStream(filename)){
            if(inputStream != null){
                props.load(inputStream);
            }
        }

        String stationTopic =  props.getProperty("dictionary.topic.station");
        String normsTopic = props.getProperty("dictionary.topic.norms");

        Properties properties =  new Properties();

        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.getProperty("kafka.bootstrap.servers"));

        KafkaProducer<String, Object> producer = new KafkaProducer<>(properties,new StringSerializer(),new JsonPOJOSerializer<>());
        ObjectMapper mapper = new ObjectMapper();

        try (producer) {
            // Przetwarzanie STACJI
            try (InputStream is = DictionaryGenerator.class.getResourceAsStream("/air_stations.json")) {
                List<Station> stations = mapper.readValue(is, new TypeReference<List<Station>>() {});

                for (Station station : stations) {
                    System.out.println("sending");
                    // Czysto i czytelnie: przekazujesz obiekt, a nie String!
                    producer.send(new ProducerRecord<>(stationTopic, station.getStationId(), station));
                }
                System.out.println("Wysyłanie danych do Kafki... Oczekiwanie na flush.");
                producer.flush();
                System.out.println("Wszystkie stacje zostały pomyślnie wysłane!");
            }

            // Przetwarzanie NORM (Teraz dopisanie tego to bajka)
            // try (InputStream is = DictionaryGenerator.class.getResourceAsStream("/dictionary/norms.json")) {
            //     List<Norm> norms = mapper.readValue(is, new TypeReference<List<Norm>>() {});
            //     for (Norm norm : norms) {
            //         producer.send(new ProducerRecord<>(normsTopic, norm.getId(), norm));
            //     }
            // }
        }
    }
}
