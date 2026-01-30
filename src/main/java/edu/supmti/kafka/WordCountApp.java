package edu.supmti.kafka;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import java.util.*;
import java.util.Properties;

public class WordCountApp {
    public static void main(String[] args) {
        
        // 1. Configuration
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "word-count-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        // 2. Construction du flux (Topology)
        StreamsBuilder builder = new StreamsBuilder();
        
        // Lire depuis le topic d'entrée (args[0])
        KStream<String, String> textLines = builder.stream(args[0], Consumed.with(Serdes.String(), Serdes.String()));

        // Logique de WordCount
        textLines
            .flatMapValues(value -> Arrays.asList(value.toLowerCase().split("\\W+"))) // Découper en mots
            .groupBy((key, word) -> word) // Grouper par mot
            .count(Materialized.as("word-counts-store")) // Compter
            .toStream()
            .mapValues(count -> Long.toString(count)) // Convertir le nombre en texte
            .to(args[1], Produced.with(Serdes.String(), Serdes.String())); // Écrire dans le topic de sortie (args[1])

        // 3. Démarrage de l'application
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();
        
        // Arrêt propre
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        System.out.println("WordCount Streaming demarre...");
    }
}