# MasterApache-Kafka

Aplicacion de demostracion de mensajeria con Spring Boot, Spring Kafka y persistencia H2. La fase de estabilizacion implementa el flujo:

```text
MessageKafkaProducer -> Kafka -> MessageKafkaConsumer -> MessageService -> H2
```

## Tecnologias

| Tecnologia | Version o alcance |
|---|---|
| Java | 17 |
| Spring Boot | 3.2.4 |
| Spring Kafka | Version gestionada por Spring Boot 3.2.4 |
| Maven | Maven Wrapper o Maven instalado |
| Persistencia | Spring Data JPA con H2 |
| Kafka local | Docker Compose con ZooKeeper y Kafka |
| Pruebas Kafka | `spring-kafka-test` con Embedded Kafka |

No se incorporan en esta fase Apache Camel, Kafka Streams, Debezium, Kafka Connect, Schema Registry ni KRaft.

## Arquitectura

`MessageEvent` es el contrato inmutable de mensajeria. `MessageEntity` es exclusivamente la entidad JPA de persistencia. El consumer no accede directamente al repositorio: delega en `MessageService`.

```plantuml
@startuml
actor ProducerClient
component MessageKafkaProducer
queue Kafka
component MessageKafkaConsumer
component MessageService
database H2

ProducerClient --> MessageKafkaProducer : MessageEvent
MessageKafkaProducer --> Kafka : JSON
Kafka --> MessageKafkaConsumer : JSON -> MessageEvent
MessageKafkaConsumer --> MessageService : saveMessage
MessageService --> H2 : MessageEntity
@enduml
```

La clase principal solo inicia Spring Boot. Los componentes Kafka son administrados mediante component scanning; no existen beans manuales duplicados.

## Contrato JSON

El evento minimo es:

```json
{"content":"hello"}
```

El producer utiliza `JsonSerializer<MessageEvent>` y el consumer utiliza `JsonDeserializer<MessageEvent>`. Las claves Kafka son `String`. Los paquetes confiables del deserializador estan restringidos a `cl.ApacheKafka.Proyecto.kafka`.

Los mensajes historicos eran `String` y pertenecian a las clases eliminadas `KafkaProducer` y `KafkaConsumer`. No se reutilizan automaticamente porque no tienen el contrato tipado actual.

## Configuracion Kafka

La configuracion principal esta en `src/main/resources/application.properties`:

```properties
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.consumer.enable-auto-commit=false
spring.kafka.listener.ack-mode=record
app.kafka.topic-name=test-topic
app.kafka.consumer-group=message-consumer-group
```

El topic local se crea mediante Docker Compose. El consumer usa el mismo group configurado en `app.kafka.consumer-group`.

## Ejecucion local

Requisitos:

- Java 17.
- Docker y Docker Compose para Kafka local.
- Maven instalado o Maven Wrapper.

Iniciar Kafka:

```bash
docker compose -f docker/docker-compose.yml up -d
```

Compilar y ejecutar:

```bash
./mvnw clean package
./mvnw spring-boot:run
```

Si el sistema no permite ejecutar el wrapper directamente:

```bash
bash mvnw clean package
bash mvnw spring-boot:run
```

Alternativamente:

```bash
mvn clean package
mvn spring-boot:run
```

## Pruebas

Las pruebas unitarias cubren producer, consumer, servicio, serializacion JSON y errores basicos. Las pruebas de persistencia usan H2. `KafkaMessageFlowIntegrationTest` utiliza Embedded Kafka y valida el flujo completo producer -> Kafka -> consumer -> service -> H2. `KafkaMessageFailureOffsetIntegrationTest` fuerza un fallo de persistencia, detiene el listener de forma coordinada y consulta el offset confirmado del consumer group.

Ejecutar la suite:

```bash
./mvnw clean test
./mvnw clean verify
```

Las pruebas de integracion no requieren un broker Docker externo. La suite debe ejecutarse con Java 17; si el entorno tiene otro Java activo, configure `JAVA_HOME` para esa ejecucion sin convertir una ruta local en requisito del proyecto.

## Decisiones de estabilizacion

- Se separo `MessageEvent` de `MessageEntity`.
- Se elimino la referencia a `JsonConverter`, que nunca existio en el historial.
- Se implemento un unico `KafkaTemplate<String, MessageEvent>`.
- Se usa `StringSerializer` para la clave y `JsonSerializer` para el valor.
- Se centralizaron topic y consumer group en propiedades.
- Se elimino el bean manual redundante del consumer.
- El consumer desactiva auto-commit y usa `ack-mode=record`; si falla la persistencia, el error handler propaga la excepcion y la prueba de offset verifica que el commit observado no avance mas alla del mensaje fallido en el escenario probado.
- Se reemplazo la prueba inexistente del endpoint `/home` por pruebas de comportamiento real.
- Se eliminaron dependencias Maven duplicadas o no utilizadas en esta fase.

## Limitaciones y trabajo pendiente

- No hay API REST para publicar eventos; el producer se verifica mediante pruebas y puede ser invocado desde codigo Spring.
- No se implementan DLT, reintentos avanzados, idempotencia ni transacciones Kafka/JPA.
- H2 se utiliza como persistencia local de demostracion.
- Docker Compose conserva el stack historico basado en ZooKeeper.
- No hay seguridad Kafka, observabilidad avanzada ni CI/CD en esta fase.
- La prueba de offset demuestra el comportamiento del escenario controlado; no implica exactamente una vez ni ausencia de duplicados. La idempotencia sigue fuera del alcance.

## Estado de la estabilizacion

La rama `fix/stabilize-kafka-core` conserva Java 17 y Spring Boot 3.2.4. El commit de estabilizacion del nucleo es `629a118`. Los cambios posteriores de documentacion y validacion deben revisarse con la suite completa antes de publicar un Pull Request.
