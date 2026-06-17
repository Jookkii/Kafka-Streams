package org.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.example.model.Norm;
import org.example.model.NormsWrapper;
import org.example.model.Station;

import java.io.InputStream;
import java.util.Properties;
import java.util.List;

public class AlarmNormsGenerator {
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

        String normsTopic = props.getProperty("dictionary.topic.norms");

        Properties properties =  new Properties();

        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.getProperty("kafka.bootstrap.servers"));

        KafkaProducer<String, Object> producer = new KafkaProducer<>(properties,new StringSerializer(),new JsonPOJOSerializer<>());
        ObjectMapper mapper = new ObjectMapper();

        try (producer) {
            // Przetwarzanie STACJI
            try (InputStream is = DictionaryGenerator.class.getResourceAsStream("/aqi_norms.json")) {
                // 1. Mapujemy cały plik na obiekt opakowujący tablicę
                NormsWrapper wrapper = mapper.readValue(is, NormsWrapper.class);

                // 2. Iterujemy po każdym progu z listy pm25
                if (wrapper.getPm25() != null) {
                    for (Norm norm : wrapper.getPm25()) {
                        // Dynamiczne tworzenie klucza: pm25_Dobry, pm25_Umiarkowany itd.
                        String kafkaKey = "pm25_" + norm.getLevel();

                        System.out.println("Sending norm with key: " + kafkaKey);

                        // Wysyłamy pojedynczy obiekt progu z unikalnym kluczem tekstowym
                        producer.send(new ProducerRecord<>(normsTopic, kafkaKey, norm));
                    }
                }
                System.out.println("Wysyłanie norm zakończone. Oczekiwanie na flush.");
                producer.flush();
            }
        }
    }
}