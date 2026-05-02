package tn.utm.kafka;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Arrays;
import com.fasterxml.jackson.databind.ObjectMapper;


import java.util.Properties;

public class SimpleProducer {
    public static void main(String[] args) throws Exception {

        System.out.println("TEST PRODUCER");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");

        try (Producer<String, String> producer = new KafkaProducer<>(props)) {

       ObjectMapper mapper = new ObjectMapper();

while (true) {
    Commande cmd = new Commande(
        "cmd-" + System.currentTimeMillis(),
        "2026-05-02",
        Arrays.asList("PC", "Souris", "Clavier"),
        1500.0
    );

    String json = mapper.writeValueAsString(cmd);

    ProducerRecord<String, String> record =
            new ProducerRecord<>("commandes", cmd.getId(), json);

    producer.send(record).get();

    System.out.println("Commande envoyée -> " + json);

    Thread.sleep(2000);
}
    }
} 
}