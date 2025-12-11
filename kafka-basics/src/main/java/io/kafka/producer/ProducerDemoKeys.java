package io.kafka.producer;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class ProducerDemoKeys {
    private static final Logger log = LoggerFactory.getLogger(ProducerDemoKeys.class.getSimpleName());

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


        for (int j = 0; j < 4; j++) {

            for (int i = 0; i < 60; i++) {

                String topic = "demo_java";
                String key = "id_" + i;
                String value = "Eventos com chave" + i;

                //Criando o pacote que será enviado ao producer
                ProducerRecord<String, String> producerRecord = new ProducerRecord<>(topic, key, value);

                //Enviando os dados com callback
                producer.send(producerRecord, new Callback() {
                    @Override
                    public void onCompletion(RecordMetadata metadata, Exception e) {
                        if (e == null) {
                            log.info("Key: " + key + " | Partition: " + metadata.partition()
                            );
                        } else {
                            log.error("Erro durante produção de evento", e);
                        }
                    }
                });
            }
        }
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }

        //Descarregando e fechando de forma sincrona
        producer.flush();
        producer.close();
    }
}
