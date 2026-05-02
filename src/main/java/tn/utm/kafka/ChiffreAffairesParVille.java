package tn.utm.kafka;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.*;

public class ChiffreAffairesParVille {

    public static void main(String[] args) throws Exception {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ca-1");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        Consumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("pos-events"));

        ObjectMapper mapper = new ObjectMapper();
        Map<String, Double> caParVille = new HashMap<>();

        long lastPrint = System.currentTimeMillis();

        while (true) {


            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

            for (ConsumerRecord<String, String> record : records) {
               Thread.sleep(200); // dans la boucle

                Map event = mapper.readValue(record.value(), Map.class);

                String ville = (String) event.get("ville");
                String type = (String) event.get("type");

                double montant = event.get("montant") != null ?
                        ((Number) event.get("montant")).doubleValue() : 0;

                caParVille.putIfAbsent(ville, 0.0);

                if (type.equals("VENTE")) {
                    caParVille.put(ville, caParVille.get(ville) + montant);
                } else if (type.equals("RETOUR")) {
                    caParVille.put(ville, caParVille.get(ville) - montant);
                }
            }

            consumer.commitSync();

            if (System.currentTimeMillis() - lastPrint > 5000) {
                System.out.println("=== Chiffre d'affaires par ville ===");
                for (String v : caParVille.keySet()) {
                    System.out.println(v + " -> " + caParVille.get(v));
                }
                lastPrint = System.currentTimeMillis();
            }
        }
    }
}
