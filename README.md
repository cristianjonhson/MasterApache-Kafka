# MasterApache-Kafka

Aplicacion de demostracion de mensajeria con Spring Boot, Spring Kafka y persistencia H2. La fase de estabilizacion implementa el flujo:

```text
MessageKafkaProducer -> Kafka -> MessageKafkaConsumer -> MessageService -> H2
```

La Fase 2 agrega el flujo de entrada HTTP:

```text
HTTP POST /api/messages -> MessagePublicationService -> MessageKafkaProducer -> Kafka
                                                   -> MessageKafkaConsumer -> MessageService -> H2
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

El producer utiliza `JsonSerializer<MessageEvent>` y el consumer utiliza `ErrorHandlingDeserializer` con `JsonDeserializer<MessageEvent>` como delegado. Las claves Kafka son `String`. Los paquetes confiables del deserializador estan restringidos a `cl.ApacheKafka.Proyecto.kafka`.

Los mensajes historicos eran `String` y pertenecian a las clases eliminadas `KafkaProducer` y `KafkaConsumer`. No se reutilizan automaticamente porque no tienen el contrato tipado actual.

## Configuracion Kafka

La configuracion principal esta en `src/main/resources/application.properties`:

```properties
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.consumer.enable-auto-commit=false
spring.kafka.listener.ack-mode=record
spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
spring.kafka.consumer.properties.spring.deserializer.value.delegate.class=org.springframework.kafka.support.serializer.JsonDeserializer
spring.kafka.consumer.properties.spring.json.trusted.packages=cl.ApacheKafka.Proyecto.kafka
spring.kafka.consumer.properties.spring.json.value.default.type=cl.ApacheKafka.Proyecto.kafka.MessageEvent
spring.kafka.producer.acks=all
spring.kafka.producer.properties.delivery.timeout.ms=10000
spring.kafka.producer.properties.request.timeout.ms=5000
spring.kafka.producer.properties.max.block.ms=5000
app.kafka.topic-name=test-topic
app.kafka.consumer-group=message-consumer-group
app.kafka.topic-partitions=1
app.kafka.dlt-topic=test-topic.DLT
app.kafka.deserialization-dlt-topic=test-topic.DESERIALIZATION.DLT
app.kafka.retry.initial-interval=1s
app.kafka.retry.max-retries=2
app.kafka.dlt-publication-timeout=5s
app.kafka.publication-timeout=10s
spring.mvc.async.request-timeout=11s
```

El topic local, `test-topic.DLT` y `test-topic.DESERIALIZATION.DLT` se crean mediante Docker Compose, todos con una particion y replication factor 1. Cada DLT debe tener al menos tantas particiones como el topic de origen porque el recoverer conserva la particion original. La aplicacion no crea topics implicitamente; el entorno debe provisionar el topic original y sus DLT antes de iniciar el consumer. El consumer usa el mismo group configurado en `app.kafka.consumer-group`.

### Reintentos y DLT

La Fase 3.2 usa `DefaultErrorHandler` de Spring Kafka 3.1.3 con un backoff exponencial acotado. La politica configurada es un intento inicial mas dos reintentos adicionales: la primera espera es 1 segundo y la segunda 2 segundos. `app.kafka.retry.max-retries=2` controla los reintentos adicionales; no habilita reintentos ilimitados.

Solo las causas raiz `TransientDataAccessException` reciben esos reintentos. `MessageService.EventIdConflictException` y `DataIntegrityViolationException` son permanentes y se envian directamente al DLT. Las excepciones desconocidas no se reintentan en esta fase y tambien se recuperan en el DLT. La prueba Embedded Kafka cuenta las llamadas reales al servicio, por lo que diferencia el intento inicial de los reintentos adicionales.

El DLT por defecto es `${app.kafka.topic-name}.DLT`. `DeadLetterPublishingRecoverer` conserva el `MessageEvent` y agrega headers con el topic, particion, offset, consumer group y la excepcion original. Los headers de stack trace y mensaje pueden contener detalles internos de la implementacion; no deben exponerse fuera de los operadores autorizados. Los logs de la aplicacion registran `eventId`, topic, particion, offset e intento, pero no el contenido completo.

La recuperacion espera el resultado de `KafkaTemplate`, exige que el future no termine con error y usa `app.kafka.dlt-publication-timeout`. Invocar `send` sin esperar el future no se considera suficiente. Si el envio falla o vence el timeout, el recoverer informa el fallo y `RetryListener.recoveryFailed` solicita la detencion controlada del listener; el offset original no se confirma. Un timeout no demuestra que Kafka no haya recibido el mensaje; puede existir una copia en el DLT.

Con `ack-mode=record`, el offset original solo avanza despues de una persistencia exitosa o despues de una publicacion DLT confirmada. Los registros siguientes de la misma particion quedan bloqueados mientras se ejecutan los reintentos. Si el proceso cae despues de publicar el DLT y antes de confirmar el offset original, el mensaje puede publicarse nuevamente en el DLT. No se garantiza exactly-once.

### Deserializacion de valores y tombstones

La Fase 3.3-A envuelve el `JsonDeserializer<MessageEvent>` con `ErrorHandlingDeserializer`. El delegado conserva los paquetes confiables restringidos a `cl.ApacheKafka.Proyecto.kafka` y el tipo por defecto `MessageEvent`; no se convierte un fallo en un `MessageEvent` artificial. Los headers de tipo del `JsonSerializer` del productor se interpretan solo dentro de esos paquetes confiables.

Un JSON mal formado, un `UUID` incompatible, un valor con forma no compatible o un mensaje historico de texto plano se recupera en `test-topic.DESERIALIZATION.DLT`. El recoverer usa un template separado con `DelegatingByTypeSerializer`: `MessageEvent` continua usando `JsonSerializer` para el DLT normal y `byte[]` usa `ByteArraySerializer` para el DLT de deserializacion. Por ello, el payload invalido se conserva byte a byte, sin convertirlo en JSON ni en texto. Los consumidores de ese DLT deben usar `ByteArrayDeserializer`.

El DLT de deserializacion conserva headers de topic, particion, offset y consumer group originales. Tambien conserva el tipo de la excepcion, pero omite stack traces, mensajes completos y headers serializados de excepcion para limitar tamano y exposicion de informacion interna. Los logs no imprimen el payload completo ni presuponen que exista `eventId`.

Un tombstone verdadero tiene valor Kafka nulo y no tiene header de excepcion de deserializacion. Se registra solo su topic, particion y offset, no se invoca `MessageService`, no se borra ninguna fila H2 y se permite el avance del offset. La clave continua usando `StringDeserializer`; esta fase no garantiza preservar byte a byte claves arbitrarias.

Si la publicacion al DLT falla o vence el timeout, el registro no se considera recuperado. El listener solicita detencion y el offset original no se confirma silenciosamente. Un timeout no demuestra que Kafka no haya recibido el mensaje; puede existir una copia en el DLT y producirse un duplicado si el proceso cae despues de publicar y antes del commit. No se garantiza exactly-once.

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

Las pruebas unitarias cubren producer, consumer, servicio, serializacion JSON, clasificacion y confirmacion de errores DLT. Las pruebas de persistencia usan H2. `KafkaMessageFlowIntegrationTest` utiliza Embedded Kafka, espera que el offset confirmado supere el offset de la segunda publicacion y valida que dos entregas del mismo evento identificado terminen en una sola fila H2. `KafkaRetryDltIntegrationTest` cuenta entregas reales, comprueba la recuperacion despues de dos fallos transitorios, publica conflictos permanentes en el DLT y verifica sus headers y offsets. `KafkaMessageFailureOffsetIntegrationTest` registra la invocacion fallida del recoverer simulado, espera la detencion automatica del listener y verifica que el offset original no avance. `KafkaDeserializationDltIntegrationTest` publica bytes reales con `ByteArraySerializer`, comprueba JSON mal formado, formas incompatibles, UUID invalido y texto plano byte a byte, valida metadata original, ignora tombstones y procesa un evento valido posterior. `KafkaDeserializationDltFailureIntegrationTest` simula el fallo del recoverer de deserializacion, espera la detencion y comprueba que el offset no avance.

`MessageSchemaEvolutionTest` usa una base H2 en memoria separada. Crea el esquema anterior sin `event_id`, inserta dos filas, arranca Hibernate con `ddl-auto=update`, consulta `INFORMATION_SCHEMA` y verifica que las filas, IDs, contenidos, columna nullable y restriccion unica se conserven. No usa `~/test`. Las pruebas de deserializacion tambien sobrescriben el datasource con H2 en memoria y no requieren un broker Kafka externo.

Ejecutar la suite:

```bash
./mvnw clean test
./mvnw clean verify
```

Las pruebas de integracion no requieren un broker Docker externo. La suite debe ejecutarse con Java 17; si el entorno tiene otro Java activo, configure `JAVA_HOME` para esa ejecucion sin convertir una ruta local en requisito del proyecto.

## API REST de publicacion

La Fase 2 expone `POST /api/messages` para publicar un evento Kafka:

```http
POST /api/messages
Content-Type: application/json
```

```json
{"content":"hello from REST"}
```

Tambien puede incluir un identificador UUID estable:

```json
{"eventId":"123e4567-e89b-12d3-a456-426614174000","content":"hello from REST"}
```

El campo `content` es obligatorio, no puede estar vacio ni contener solo espacios y admite hasta 4000 caracteres. `eventId` es opcional en HTTP, pero si se envia debe ser un UUID valido. Si falta, la API genera un UUID para ese intento y lo devuelve solamente en una respuesta exitosa. El DTO HTTP es independiente de `MessageEvent` y `MessageEntity`.

Cuando Kafka confirma la publicacion con `acks=all`, la API responde `202 Accepted`:

```json
{
  "status":"ACCEPTED",
  "publicationStatus":"ACKNOWLEDGED",
  "eventId":"123e4567-e89b-12d3-a456-426614174000",
  "topic":"test-topic",
  "partition":0,
  "offset":12
}
```

`202` confirma solamente la publicacion observada por el productor. No confirma que el consumidor haya recibido el evento ni que H2 lo haya persistido. El consumidor y la persistencia pueden ejecutarse de forma concurrente con la respuesta HTTP.

Los errores de entrada y JSON mal formado responden `400` con `publicationStatus=NOT_ATTEMPTED`. Si el executor rechaza la tarea antes de invocar al productor, responde `503` con `publicationStatus=NOT_ATTEMPTED`. Un fallo del productor después de iniciar la llamada responde `503` con `publicationStatus=NOT_CONFIRMED`: el fallo conocido no prueba que Kafka no haya recibido el mensaje. Si se agota el limite de 10 segundos esperando la confirmacion, responde `504` con `publicationStatus=UNKNOWN`, porque el timeout no demuestra que Kafka no haya recibido el mensaje. Esto incluye `java.util.concurrent.TimeoutException` y `org.apache.kafka.common.errors.TimeoutException`. Un fallo inesperado responde `500` sin detalles internos.

La llamada inicial al producer se ejecuta en un executor acotado para que una espera de metadata no bloquee el hilo HTTP. `app.kafka.publication-timeout=10s` es el limite de la operacion de publicacion y `spring.mvc.async.request-timeout=11s` es el limite exterior de Spring MVC. Una tarea que sigue en la cola comprueba el deadline antes de invocar al producer y no inicia el envio si ya expiro. Existe una carrera inevitable entre esa comprobacion y el inicio de la llamada: si el envio ya comenzo cuando vence el timeout, no se cancela de forma segura y puede terminar posteriormente; por eso el resultado es `UNKNOWN` y un retry puede duplicar el evento.

Las pruebas HTTP de timeout y saturacion usan `MockMvc`: miden desde antes de iniciar la solicitud hasta el dispatch de la respuesta y verifican el status HTTP, pero no abren un servidor ni prueban el timeout externo de Spring MVC en un socket real. Ese timeout externo queda no verificado en esta fase.

La API no implementa idempotencia HTTP completa ni ofrece URL de seguimiento. Un cliente que reintente despues de un timeout puede producir duplicados si no reutiliza el mismo `eventId`.

La Fase 3.1 agrega deduplicacion de persistencia para eventos con `eventId`. Dos entregas Kafka del mismo UUID y contenido terminan en una sola fila H2. El mismo contenido con UUID distintos representa dos eventos y crea dos filas. El mismo UUID con contenido distinto es un conflicto y no sobrescribe la fila existente. Esto no es exactly-once ni una garantia completa de idempotencia HTTP: si la API genera el UUID y la respuesta se pierde, un reintento que no reutilice ese UUID puede crear otro evento.

Los eventos JSON legacy que solo contienen `content` siguen siendo aceptados con `eventId=null`, pero no tienen garantia de deduplicacion. Los mensajes historicos en texto plano siguen fuera de compatibilidad automatica. La columna `event_id` es nullable y unica; H2 permite varias filas con valor nulo, por lo que las filas legacy existentes se conservan. La configuracion JPA usa `ddl-auto=update`: el cambio esperado es aditivo, agrega la columna nullable y su indice unico; no se debe ejecutar sobre una base persistente sin respaldo y verificacion del esquema.

Los logs de publicacion registran topic, particion y offset, pero no el contenido del mensaje. El consumer tambien registra la persistencia sin incluir el payload.

## Decisiones de estabilizacion

- Se separo `MessageEvent` de `MessageEntity`.
- Se elimino la referencia a `JsonConverter`, que nunca existio en el historial.
- Se implemento un unico `KafkaTemplate<String, MessageEvent>`.
- Se usa `StringSerializer` para la clave y `JsonSerializer` para el valor.
- Se centralizaron topic y consumer group en propiedades.
- Se elimino el bean manual redundante del consumer.
- El consumer desactiva auto-commit y usa `ack-mode=record`; si falla la persistencia, `RetryListener.recoveryFailed` solicita la detencion del listener cuando falla el recoverer y la prueba de offset verifica que el commit observado no avance mas alla del mensaje fallido en el escenario probado.
- El consumer usa reintentos acotados y un DLT confirmado de forma sincronica. Un fallo del envio DLT detiene el listener y conserva el offset sin confirmar.
- Se reemplazo la prueba inexistente del endpoint `/home` por pruebas de comportamiento real.
- Se eliminaron dependencias Maven duplicadas o no utilizadas en esta fase.

## Limitaciones y trabajo pendiente

- La API REST `POST /api/messages` confirma solamente la publicacion Kafka; no ofrece seguimiento del consumo ni de la persistencia.
- No se implementan transacciones Kafka/JPA ni exactly-once. La deduplicacion de persistencia por `eventId` no equivale a idempotencia HTTP completa.
- Las claves Kafka siguen usando `StringDeserializer`; la Fase 3.3-A no garantiza preservacion byte a byte de claves arbitrarias. El tratamiento de errores de clave queda pendiente.
- No existe reprocesamiento automatico del DLT. La inspeccion de `test-topic.DESERIALIZATION.DLT` debe usar `ByteArrayDeserializer`, revisar metadata y decidir manualmente si el productor debe corregirse, el mensaje debe descartarse o se necesita una herramienta controlada de reprocesamiento.
- La confirmacion del producer usa `acks=all`, `max.block.ms=5000`, `delivery.timeout.ms=10000` y `request.timeout.ms=5000`. El timeout de la API es configurable mediante `app.kafka.publication-timeout` y comienza con 10 segundos.
- `eventId` se conserva en HTTP, Kafka y H2. La deduplicacion usa una restriccion unica de base de datos y compara el contenido ante conflictos; no cubre reintentos HTTP que generen IDs diferentes.
- H2 se utiliza como persistencia local de demostracion.
- Docker Compose conserva el stack historico basado en ZooKeeper.
- No hay seguridad Kafka, observabilidad avanzada ni CI/CD en esta fase.
- La prueba de offset demuestra el comportamiento del escenario controlado; no implica exactamente una vez ni ausencia de duplicados. La idempotencia sigue fuera del alcance.
- La prueba de offset usa latches para observar la entrada al servicio simulado y la invocacion fallida del recoverer; espera la detencion automatica antes de consultar el offset. La API deprecated de consulta individual fue reemplazada por `committed(Set<TopicPartition>, Duration)`; la prueba no demuestra recuperacion general del error handler ni publica realmente en el DLT.
- Antes de iniciar una nueva version contra `~/test`, detener la aplicacion, liberar el lock de H2 y copiar `~/test.mv.db` y cualquier archivo auxiliar a una ubicacion de respaldo. Verificar que la copia puede abrirse; opcionalmente generar tambien un script SQL con la herramienta de H2. No ejecutar `ddl-auto=update` sobre la base persistente sin ese respaldo y sin repetir primero la prueba aislada de evolucion de esquema.

## Estado de la estabilizacion

La rama `fix/stabilize-kafka-core` conserva Java 17 y Spring Boot 3.2.4. El commit de estabilizacion del nucleo es `629a118`. Los cambios posteriores de documentacion y validacion deben revisarse con la suite completa antes de publicar un Pull Request.
