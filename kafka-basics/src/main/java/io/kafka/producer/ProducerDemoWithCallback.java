package io.kafka.producer;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class ProducerDemoWithCallback {
    private static final Logger log = LoggerFactory.getLogger(ProducerDemoWithCallback.class.getSimpleName());

    public static void main(String[] args) {
        log.info("I'm a Kafka Producer");

        //Criando as propriedades do producer
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "127.0.0.1:9092");

        //Definindo os serializadores
        properties.setProperty("key.serializer", StringSerializer.class.getName());
        properties.setProperty("value.serializer", StringSerializer.class.getName());
        properties.setProperty("batch.size", "400");

        //Criando um producer kafka
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);

        for (int j = 0; j < 10; j++) {

            for (int i = 0; i < 40; i++) {

                //Criando o pacote que será enviado ao producer
                ProducerRecord<String, String> producerRecord = new ProducerRecord<>("demo_java", "Evento " + i);

                //Enviando os dados com callback
                producer.send(producerRecord, new Callback() {
                    @Override
                    public void onCompletion(RecordMetadata metadata, Exception e) {
                        if (e == null) {
                            log.info("Novos metadados recebidos \n" +
                                    "Topic " + metadata.topic() + "\n" +
                                    "Partition " + metadata.partition() + "\n" +
                                    "Offset " + metadata.offset() + "\n" +
                                    "Timestamp " + metadata.timestamp());
                        } else {
                            log.error("Erro durante produção de evento", e);
                        }
                    }
                });
            }

            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }

        //Descarregando e fechando de forma sincrona
        producer.flush();
        producer.close();
    }
}
