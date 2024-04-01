package cl.ApacheKafka.Proyecto;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MasterApacheKafkaApplicationTests {

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void contextLoads() {
        // Verificar que el contexto de la aplicación se cargue correctamente
        assertThat(port).isNotZero();
        assertThat(restTemplate).isNotNull();
    }

    @Test
    void testHomePage() {
    	 // Ejemplo de prueba de una solicitud HTTP
        String url = "http://localhost:" + port + "/home";
        ResponseEntity<String> response = restTemplate.getForEntity(url, String.class);
        
        // Verificar que la solicitud sea exitosa (código 200 OK)
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        
        // Verificar que la respuesta contenga el mensaje esperado
        assertThat(response.getBody()).contains("Welcome to MasterApache-Kafka");
    }
}
