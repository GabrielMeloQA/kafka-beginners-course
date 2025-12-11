# Kafka Beginners Course

Um repositório com exemplos, exercícios e templates para aprender Apache Kafka do básico ao intermediário. O objetivo é fornecer conteúdos práticos (producers, consumers, tópicos, serialização, consumer groups, Streams e Connect) que podem ser executados localmente via Docker ou em ambientes de desenvolvimento (Java/Python/Node).

> Público-alvo: desenvolvedores e QA com pouco ou nenhum contato com Kafka que querem aprender conceitos e praticar com exemplos reais.

---

## Conteúdo deste repositório (exemplo de organização)
- `docker/` - arquivos Docker / docker-compose para iniciar Kafka e dependências (ZooKeeper, Schema Registry opcional).
- `examples/producer/*` - exemplos de producers (Java, Python, Node).
- `examples/consumer/*` - exemplos de consumers (Java, Python, Node).
- `examples/streams/` - exemplos com Kafka Streams ou ksqlDB.
- `examples/connect/` - exemplos de connectors (JDBC, FileSink, etc).
- `schemas/` - esquemas Avro/JSON Schema (se aplicável).
- `scripts/` - scripts utilitários (criar tópicos, enviar mensagens de teste).
- `exercises/` - enunciados e testes das atividades propostas.

> Ajuste a estrutura acima de acordo com o conteúdo real do repositório.

---

## Pré-requisitos
Opcionalmente você pode usar Confluent Cloud em vez do cluster local.

- Docker e Docker Compose (recomendado para ambientes locais)
- Java 11+ (para exemplos Java/Kafka Streams)
- Maven ou Gradle (se usar exemplos Java)
- Python 3.8+ (se usar exemplos Python)
- Node.js (se houver exemplos em JS)
- `kafkacat` / `kcat` (útil para testes rápidos)
- (Opcional) Confluent Platform / Schema Registry se usar Avro/Schema Registry

---

## Iniciando um Kafka local (exemplo com Docker Compose)

Exemplo mínimo (pode estar em `docker/docker-compose.yml`):

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
  kafka:
    image: confluentinc/cp-kafka:7.4.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

Subir o ambiente:
```bash
cd docker
docker compose up -d
```

Criar um tópico de exemplo:
```bash
docker exec -it $(docker ps -qf "ancestor=confluentinc/cp-kafka") \
  kafka-topics --bootstrap-server localhost:9092 --create --topic users --partitions 3 --replication-factor 1
```

Ver tópicos:
```bash
docker exec -it <kafka-container> kafka-topics --bootstrap-server localhost:9092 --list
```

---

## Testando com console producer/consumer

Producer (console):
```bash
docker exec -it <kafka-container> kafka-console-producer --broker-list localhost:9092 --topic users
> {"id":1,"name":"Gabriel","email":"gabriel@example.com"}
```

Consumer (console):
```bash
docker exec -it <kafka-container> kafka-console-consumer --bootstrap-server localhost:9092 --topic users --from-beginning
```

Substitua `<kafka-container>` pelo nome/ID do container Kafka (use `docker ps`).

---

## Exemplos de execução por tecnologia

Java (exemplo Maven):
```bash
cd examples/producer/java
mvn clean package
java -jar target/kafka-producer-example.jar --bootstrap.servers=localhost:9092 --topic=users
```

Python (kafka-python):
```bash
cd examples/producer/python
pip install -r requirements.txt
python producer.py --bootstrap localhost:9092 --topic users
```

Node.js (kafkajs):
```bash
cd examples/producer/node
npm install
node producer.js --broker localhost:9092 --topic users
```

Adapte os comandos conforme os exemplos presentes no repositório.

---

## Formato das mensagens e esquemas

Sugestão de mensagens (JSON simples):
```json
{
  "id": 123,
  "name": "Fulano",
  "email": "fulano@example.com",
  "createdAt": "2025-01-01T12:00:00Z"
}
```

Se utilizar Avro/Schema Registry:
- Coloque os arquivos de schema em `schemas/`
- Exemplos de serialização/ desserialização devem apontar para o Schema Registry (ex.: `http://localhost:8081`)

---

## Boas práticas apresentadas no curso
- Usar keys para particionamento determinístico (por exemplo userId como key)
- Modelagem de tópicos por domínio (eventos relacionados agrupados)
- Durabilidade e retention: configurar retention apropriada por tópico
- Consumer groups para escalar consumidores
- Idempotência do producer quando necessário (enable.idempotence=true)
- Monitoramento: métricas JMX, logs e liveness/health checks

---

## Exercícios / Módulos sugeridos
1. Conceitos básicos: brokers, tópicos, partições, offset
2. Producers e Consumers básicos (console e programático)
3. Consumer Groups e rebalancing
4. Serialização: JSON vs Avro (Schema Registry)
5. Exactly-once e idempotence (conceito e demo)
6. Kafka Streams: agregações e joins
7. Kafka Connect: sink e source simples
8. Testes: usar Testcontainers ou Embedded Kafka

Cada módulo deve conter enunciado, objetivo, passos e testes de validação (se aplicável).

---

## Testes e integração contínua
- Recomenda-se usar Testcontainers para testes de integração (Java/Python).
- Pipelines CI podem subir um Kafka leve ou usar Testcontainers para executar testes automatizados.
- Exemplos de comando de teste:
```bash
mvn test
pytest -q
npm test
```

---

## Contribuição
- Abra uma issue para sugerir novos exercícios ou relatar problemas.
- Para PRs:
  - Siga a estrutura do repositório
  - Inclua README ou instruções específicas para qualquer novo exemplo
  - Adicione testes quando possível

---

## Recursos e leitura recomendada
- Documentação oficial do Apache Kafka: https://kafka.apache.org
- Confluent Platform docs: https://docs.confluent.io
- Kafka Streams guide, Kafka Connect docs, Schema Registry

---

## Licença
Escolha uma licença adequada (ex.: MIT, Apache-2.0). Se ainda não houver uma, adicione `LICENSE` na raiz.

---

## Contato
Se tiver dúvidas ou precisar de material adicional, abra uma issue ou contate o mantenedor.
