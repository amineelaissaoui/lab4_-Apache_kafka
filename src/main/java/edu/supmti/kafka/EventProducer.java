package edu.supmti.kafka;

import java.util.Properties;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

public class EventProducer {
    public static void main(String[] args) throws Exception {
        
        // 1. Vérifier que le nom du topic est donné en argument
        if (args.length == 0) {
            System.out.println("Entrer le nom du topic");
            return;
        }
        
        String topicName = args[0].toString();
        
        // 2. Configuration du Producteur
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092"); // Adresse du serveur Kafka
        props.put("acks", "all"); // Confirmation de réception
        props.put("retries", 0);  // Nombre d'essais en cas d'échec
        props.put("batch.size", 16384);
        props.put("buffer.memory", 33554432);
        
        // Sérialisation (transformer les objets en texte pour le réseau)
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        // 3. Création de l'instance du Producteur
        Producer<String, String> producer = new KafkaProducer<String, String>(props);

        // 4. Envoi de 10 messages (chiffres de 0 à 9)
        for (int i = 0; i < 10; i++) {
            producer.send(new ProducerRecord<String, String>(topicName, Integer.toString(i), Integer.toString(i)));
            System.out.println("Message " + i + " envoye avec succes");
        }

        // 5. Fermeture
        producer.close();
    }
}