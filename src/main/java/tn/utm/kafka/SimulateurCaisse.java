package tn.utm.kafka;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.*;

public class SimulateurCaisse {

    public static void main(String[] args) throws Exception {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // important
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        Producer<String, String> producer = new KafkaProducer<>(props);

        ObjectMapper mapper = new ObjectMapper();
        Random rand = new Random();

        String[] villes = {"Tunis", "Sousse", "Sfax", "Bizerte", "Gabes"};

        while (true) {

            String ville = villes[rand.nextInt(villes.length)];

            String type;
            int r = rand.nextInt(100);
            if (r < 70) type = "VENTE";
            else if (r < 80) type = "RETOUR";
            else type = "OUVERTURE";

            Map<String, Object> event = new HashMap<>();
            event.put("type", type);
            event.put("idCaisse", "CAISSE-" + ville + "-" + rand.nextInt(10));
            event.put("ville", ville);
            event.put("timestamp", new Date().toString());

            if (!type.equals("OUVERTURE")) {
                event.put("montant", 5 + rand.nextInt(500));
            }

            event.put("produits", Arrays.asList("pain", "lait"));

            String json = mapper.writeValueAsString(event);

            producer.send(new ProducerRecord<>("pos-events", ville, json));

            System.out.println("Event -> " + json);

            Thread.sleep(100 + rand.nextInt(400));
        }
    }
}