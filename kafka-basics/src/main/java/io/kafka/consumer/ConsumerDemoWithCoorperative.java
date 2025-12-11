package io.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

public class ConsumerDemoWithCoorperative {
    private static final Logger log = LoggerFactory.getLogger(ConsumerDemoWithCoorperative.class.getSimpleName());

    public static void main(String[] args) {
        log.info("I'm a Kafka Producer");

        String topic = "demo_java";
        String groudId = "java-application";

        Properties properties = new Properties();

        properties.setProperty("bootstrap.servers", "127.0.0.1:9092");

        //Definindo a Deserialização das keys, valores e configs
        properties.setProperty("key.deserializer", StringDeserializer.class.getName());
        properties.setProperty("value.deserializer", StringDeserializer.class.getName());
        properties.setProperty("group.id", groudId);
        properties.setProperty("auto.offset.reset", "earliest");
        properties.setProperty("partition.assignment.strategy", CooperativeStickyAssignor.class.getName());

        //Consumer
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties);

        //Referenciar a Thread principal para o desligamento do consumer
        final Thread mainThread = Thread.currentThread();

        //Gancho de desligamento
        Runtime.getRuntime().addShutdownHook(new Thread() {
            public void run() {
                log.info("Foi detectado um desligamento. Prosseguindo para chamar um consumer.wakeup()...");
                consumer.wakeup();

                try {
                    mainThread.join();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        });
        try {
            //Amarrando o consumer ao tópico
            consumer.subscribe(Arrays.asList(topic));

            while (true) {

                log.info("Pooling");

                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    log.info("Key " + record.key() + " | Value " + record.value() + " | Partition " + record.partition());
                    log.info("Topic " + record.topic() + " | Offset " + record.offset());
                }
            }
        } catch (WakeupException e) {
            log.info("Consumer está começando a desligar.");
        } catch (Exception e) {
            log.info("Exceção inesperada no consumer.", e);
        } finally {
            consumer.close(); //Comando fechará o consumer, e vai gerar o commit dos offsets (IMPORTANTE)
            log.info("O consumer está desligando de forma graciosa.");
        }
    }
}
