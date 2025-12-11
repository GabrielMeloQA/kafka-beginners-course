package io.kafka.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class ProducerDemo {
    private static final Logger log = LoggerFactory.getLogger(ProducerDemo.class.getSimpleName());

    public static void main(String[] args) {
        log.info("I'm a Kafka Producer");

        //Criando as propriedades do producer
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "127.0.0.1:9092");

        //Definindo os serializadores
        properties.setProperty("key.serializer", StringSerializer.class.getName());
        properties.setProperty("value.serializer", StringSerializer.class.getName());

        //Criando um producer kafka
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);

        //Criando o pacote que será enviado ao producer
        ProducerRecord<String, String> producerRecord = new ProducerRecord<>("demo_java", "Hello World");

        //Enviando os dados
        producer.send(producerRecord);

        //Descarregando e fechando de forma sincrona
        producer.flush();
        producer.close();


    }
}
