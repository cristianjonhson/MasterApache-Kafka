# MasterApache-Kafka

Proyecto de demostración para Apache Kafka con Spring Boot que implementa un sistema de mensajería con productor y consumidor, utilizando persistencia en base de datos H2.

## 📋 Descripción

Este proyecto es una aplicación Spring Boot que demuestra la integración con Apache Kafka para el procesamiento de mensajes en tiempo real. Los mensajes recibidos a través de Kafka son consumidos y almacenados en una base de datos H2 embebida.

## 🏗️ Arquitectura del Proyecto

### Estructura de Carpetas

```
MasterApache-Kafka/
├── docker/
│   └── docker-compose.yml          # Configuración de Kafka y Zookeeper
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── cl/
│   │   │       └── ApacheKafka/
│   │   │           └── Proyecto/
│   │   │               ├── MasterApacheKafkaApplication.java  # Clase principal
│   │   │               ├── config/
│   │   │               │   └── KafkaConfig.java               # Configuración de Kafka
│   │   │               ├── dto/
│   │   │               │   └── MessageEntity.java             # Entidad de mensaje
│   │   │               ├── kafka/
│   │   │               │   └── MessageEntityKafkaConsumer.java # Consumidor Kafka
│   │   │               ├── repository/
│   │   │               │   └── IMessageRepository.java        # Repositorio JPA
│   │   │               └── service/
│   │   │                   └── MessageService.java            # Servicio de negocio
│   │   └── resources/
│   │       └── application.properties                         # Configuración de la aplicación
│   └── test/
│       └── java/
│           └── cl/
│               └── ApacheKafka/
│                   └── Proyecto/
│                       └── MasterApacheKafkaApplicationTests.java
├── mvnw                                                        # Maven Wrapper (Unix)
├── mvnw.cmd                                                    # Maven Wrapper (Windows)
└── pom.xml                                                     # Configuración Maven
```

### Componentes Principales

- **Config**: Configuración de beans de Kafka (Producer Factory, Consumer Factory)
- **DTO**: Entidades de transferencia de datos y persistencia
- **Kafka**: Consumidores y productores de mensajes Kafka
- **Repository**: Capa de acceso a datos con Spring Data JPA
- **Service**: Lógica de negocio para procesamiento de mensajes

## 🔧 Tecnologías y Versiones

| Tecnología | Versión |
|-----------|---------|
| **Java** | 17 |
| **Spring Boot** | 3.2.4 |
| **Spring Kafka** | (incluido en Spring Boot 3.2.4) |
| **Maven** | 3.9.5 |
| **H2 Database** | (runtime) |
| **Apache Kafka** | Latest (via Docker) |
| **Zookeeper** | Latest (via Docker) |
| **Lombok** | (incluido en Spring Boot) |

### Dependencias Principales

```xml
<!-- Spring Boot & Web -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-web</artifactId>
</dependency>

<!-- Spring Kafka -->
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>

<!-- Spring Data JPA -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-data-jpa</artifactId>
</dependency>

<!-- H2 Database -->
<dependency>
    <groupId>com.h2database</groupId>
    <artifactId>h2</artifactId>
</dependency>

<!-- JSON Serialization -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-json</artifactId>
</dependency>
```

## 📦 Requisitos Previos

Antes de ejecutar el proyecto, asegúrate de tener instalado:

1. **Java 17** o superior
   ```bash
   java -version
   ```

2. **Maven 3.6+** (opcional, el proyecto incluye Maven Wrapper)
   ```bash
   mvn -version
   ```

3. **Docker y Docker Compose** (para ejecutar Kafka y Zookeeper)
   ```bash
   docker --version
   docker-compose --version
   ```

## 🚀 Instalación y Ejecución

### 1. Clonar el Repositorio

```bash
git clone https://github.com/cristianjonhson/MasterApache-Kafka.git
cd MasterApache-Kafka
```

### 2. Iniciar Kafka y Zookeeper

Desde la raíz del proyecto, ejecuta:

```bash
cd docker
docker-compose up -d
```

Esto iniciará:
- **Zookeeper** en el puerto `2181`
- **Kafka** en el puerto `9092`
- **Topic creado automáticamente**: `test-topic`

Para verificar que los contenedores están corriendo:

```bash
docker-compose ps
```

### 3. Compilar el Proyecto

#### Con Maven Wrapper (Recomendado):

**En Unix/Linux/macOS:**
```bash
./mvnw clean install
```

**En Windows:**
```bash
mvnw.cmd clean install
```

#### Con Maven instalado:
```bash
mvn clean install
```

### 4. Ejecutar la Aplicación

#### Opción 1: Usando Maven Wrapper

**En Unix/Linux/macOS:**
```bash
./mvnw spring-boot:run
```

**En Windows:**
```bash
mvnw.cmd spring-boot:run
```

#### Opción 2: Usando Maven instalado
```bash
mvn spring-boot:run
```

#### Opción 3: Ejecutando el JAR compilado
```bash
java -jar target/MasterApache-Kafka-0.0.1-SNAPSHOT.jar
```

### 5. Verificar que la Aplicación está Corriendo

La aplicación iniciará en el puerto por defecto `8080`. Deberías ver en los logs:

```
Started MasterApacheKafkaApplication in X.XXX seconds
```

## 🔍 Configuración

### application.properties

```properties
# Nombre de la aplicación
spring.application.name=MasterApache-Kafka

# Configuración de Kafka Consumer
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.consumer.group-id=my-consumer-group
spring.kafka.consumer.auto-offset-reset=earliest
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer
spring.kafka.consumer.properties.spring.json.trusted.packages=*

# Configuración de Kafka Producer
spring.kafka.producer.bootstrap-servers=localhost:9092
spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer

# Topic de Kafka
spring.kafka.topic-name=test-topic

# Configuración de H2 Database
spring.datasource.url=jdbc:h2:~/test
spring.datasource.driverClassName=org.h2.Driver
spring.datasource.username=sa
spring.datasource.password=password
spring.jpa.database-platform=org.hibernate.dialect.H2Dialect
spring.h2.console.enabled=true

# Hibernate DDL
spring.jpa.hibernate.ddl-auto=update
```

### Acceso a la Consola H2

Una vez iniciada la aplicación, puedes acceder a la consola de H2 en:

```
http://localhost:8080/h2-console
```

**Credenciales:**
- **JDBC URL**: `jdbc:h2:~/test`
- **Username**: `sa`
- **Password**: `password`

## 📨 Funcionalidades

### Consumidor de Mensajes Kafka

El consumidor está configurado para escuchar el topic `test-topic`:

```java
@KafkaListener(topics = "test-topic", groupId = "mygroup")
public void consumeMessageEntity(MessageEntity messageEntity){
    LOGGER.info("MessageEntity received -> {}", messageEntity.toString());
}
```

Los mensajes recibidos son:
1. Deserializados automáticamente a objetos `MessageEntity`
2. Registrados en los logs
3. Almacenados en la base de datos H2

### Productor de Mensajes Kafka

El proyecto incluye la configuración para un productor de Kafka que puede enviar mensajes al topic configurado.

## 🧪 Pruebas

### Ejecutar Tests

```bash
./mvnw test
```

o

```bash
mvn test
```

### Tests Incluidos

- **MasterApacheKafkaApplicationTests**: Pruebas de contexto y endpoints

## 🛠️ Comandos Útiles

### Docker Compose

```bash
# Iniciar servicios
docker-compose up -d

# Ver logs
docker-compose logs -f

# Detener servicios
docker-compose down

# Detener y eliminar volúmenes
docker-compose down -v
```

### Maven

```bash
# Limpiar proyecto
./mvnw clean

# Compilar sin tests
./mvnw clean install -DskipTests

# Ejecutar tests específicos
./mvnw test -Dtest=MasterApacheKafkaApplicationTests

# Empaquetar aplicación
./mvnw package
```

### Kafka CLI (desde contenedor Docker)

```bash
# Entrar al contenedor de Kafka
docker exec -it docker-kafka-1 bash

# Listar topics
kafka-topics.sh --list --bootstrap-server localhost:9092

# Crear un topic manualmente
kafka-topics.sh --create --topic mi-topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Producir mensajes manualmente
kafka-console-producer.sh --broker-list localhost:9092 --topic test-topic

# Consumir mensajes manualmente
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --from-beginning
```

## 🐛 Troubleshooting

### Problema: Kafka no se conecta

**Solución**: Verifica que Docker esté corriendo y que los contenedores estén activos:
```bash
docker ps
```

### Problema: Puerto 9092 ya en uso

**Solución**: Cambia el puerto en `docker-compose.yml` o detén el servicio que está usando el puerto:
```bash
lsof -i :9092  # En Unix/Linux/macOS
netstat -ano | findstr :9092  # En Windows
```

### Problema: Error de compilación Java

**Solución**: Verifica la versión de Java:
```bash
java -version
```
Asegúrate de tener Java 17 o superior.

### Problema: Base de datos H2 no accesible

**Solución**: Verifica que `spring.h2.console.enabled=true` esté en `application.properties` y que la aplicación esté corriendo en el puerto 8080.

## 📚 Recursos Adicionales

- [Spring Kafka Documentation](https://spring.io/projects/spring-kafka)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring Boot Reference](https://docs.spring.io/spring-boot/docs/3.2.4/reference/htmlsingle/)
- [H2 Database Documentation](https://www.h2database.com/html/main.html)

## 👤 Autor

**Cristian Jonhson**
- GitHub: [@cristianjonhson](https://github.com/cristianjonhson)

## 📄 Licencia

Este proyecto es un demo/proyecto educativo para demostrar la integración de Spring Boot con Apache Kafka.

---

⭐ Si este proyecto te fue útil, no olvides dar una estrella en GitHub!
