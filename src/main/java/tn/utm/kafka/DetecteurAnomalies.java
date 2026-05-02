package tn.utm.kafka;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.*;

public class DetecteurAnomalies {

    public static void main(String[] args) throws Exception {

        // CONSUMER
        Properties cprops = new Properties();
        cprops.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        cprops.put(ConsumerConfig.GROUP_ID_CONFIG, "alerte-1");
        cprops.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cprops.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Consumer<String, String> consumer = new KafkaConsumer<>(cprops);
        consumer.subscribe(Collections.singletonList("pos-events"));

        // PRODUCER
        Properties pprops = new Properties();
        pprops.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        pprops.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pprops.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        Producer<String, String> producer = new KafkaProducer<>(pprops);

        ObjectMapper mapper = new ObjectMapper();

        while (true) {

            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

            for (ConsumerRecord<String, String> record : records) {

                Map event = mapper.readValue(record.value(), Map.class);

                String type = (String) event.get("type");

                if ("RETOUR".equals(type)) {

                    double montant = ((Number) event.get("montant")).doubleValue();

                    if (montant > 200) {

                        String alerte = "ALERTE RETOUR > 200 : " + record.value();

                        producer.send(new ProducerRecord<>("alertes-retours", record.key(), alerte));

                        System.out.println(alerte);
                    }
                }
            }
        }
    }
}