# Revision acotada de Fase 3.2

Fecha: 2026-12-29

## Conexion accidental a `~/test`

Una ejecucion inicial de la suite se realizo antes de aislar todos los contextos `@SpringBootTest`. `MessagePublicationHttpTimeoutTest` y `MasterApacheKafkaApplicationTests` heredaban el datasource por defecto y conectaron a `~/test`.

La ejecucion posterior fue corregida para usar H2 en memoria en ambos tests. Los tests de persistencia ya usaban bases aisladas. No se debe volver a ejecutar la aplicacion contra `~/test` sin detener procesos, respaldar la base y verificar primero la evolucion de esquema en H2.

El archivo original no fue borrado ni movido. Se creo una copia posterior fuera del repositorio para preservarlo. La ubicacion y el hash de esa copia no forman parte de esta documentacion. Una coincidencia de hashes entre el archivo actual y una copia solo demuestra que ambos eran iguales en el momento de compararlos; no demuestra cual era el estado de la base antes de la conexion accidental ni que la copia sea recuperable.

## Fallo de publicacion al DLT

`KafkaMessageFailureOffsetIntegrationTest` reemplaza el `DeadLetterPublishingRecoverer` por un mock que registra su invocacion y falla al publicar. La prueba espera la detencion automatica del contenedor y consulta el offset confirmado del mismo `TopicPartition` y consumer group. Verifica que el offset no avance mas alla del registro fallido.

La implementacion solicita la detencion desde `RetryListener.recoveryFailed`, usando el contenedor asociado al handler durante la recuperacion. Esto evita confirmar el offset original y evita un loop caliente, pero deja el listener detenido para intervencion o reinicio controlado. El recoverer usado por esta prueba es simulado; la publicacion real con error y timeout se cubre en pruebas unitarias separadas.

## Verificacion

La suite aislada debe ejecutarse con:

```text
JAVA_HOME=$(/usr/libexec/java_home -v 17) ./mvnw clean verify
```

Los tests `@SpringBootTest` relevantes usan `jdbc:h2:mem`; los tests Kafka usan Embedded Kafka. Esta revision no requiere ni debe iniciar la aplicacion apuntando a `~/test`.

El DLT debe tener al menos tantas particiones como el topic de origen porque el recoverer conserva la particion original al enrutar el registro. Docker Compose crea ambos topics con una particion en el escenario local; un despliegue con mas particiones debe provisionar el DLT de forma compatible.

## Decision de arquitectura

La version actual usa reintentos bloqueantes en la misma particion: es la opcion minima para Fase 3.2, conserva orden estricto y ya esta cubierta por pruebas de entregas, DLT y offsets. Su coste es que un registro bloquea los siguientes registros de esa particion durante los backoffs y que un fallo del DLT detiene el listener.

Los topics de reintento separados son preferibles si se necesita aislar mensajes defectuosos, evitar bloquear particiones, controlar escalabilidad o aplicar ventanas de reintento largas. Requieren mas topologia y operacion: topics por intervalo, routing, propagacion de headers, retencion, ordenamiento y una politica explicita para el retorno al topic principal.

Recomendacion: conservar los reintentos bloqueantes para esta fase y cambiar a topics de reintento separados solo como una fase posterior, cuando exista un requisito concreto de throughput, aislamiento u ordenamiento que justifique la complejidad.
