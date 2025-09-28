package com.example.sdet.integration;

import com.example.sdet.model.User;
import com.example.sdet.repository.UserRepository;
import io.qameta.allure.Allure;
import io.qameta.allure.Description;
import io.qameta.allure.Epic;
import io.qameta.allure.Feature;
import io.qameta.allure.Story;
import io.qameta.allure.restassured.AllureRestAssured;
import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.support.TestPropertySourceUtils;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@ContextConfiguration(initializers = UserControllerTest.Initializer.class)
// Аннотации Allure для всего класса
@Epic("User Management")
@Feature("User Registration")
class UserControllerTest {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine");

    @Container
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.3.0"));

    @Autowired
    private UserRepository userRepository;

    @LocalServerPort
    private Integer port;

    @BeforeEach
    void setUp() {
        RestAssured.baseURI = "http://localhost";
        RestAssured.port = port;
        // Добавляем фильтр Allure в RestAssured
        RestAssured.filters(new AllureRestAssured());
    }

    @Test
    @DisplayName("Успешная регистрация пользователя и отправка события в Kafka")
    @Description("Этот тест проверяет полный happy path сценарий регистрации: POST-запрос, ответ API, запись в БД и сообщение в Kafka.")
    @Story("Happy Path Registration")
    void shouldRegisterUserAndSendKafkaMessage() {
        // === GIVEN ===
        String requestBody = """
                {
                    "email": "test@example.com",
                    "password": "password123"
                }
                """;
        Allure.step("Подготовка тестовых данных", () -> {
            Allure.addAttachment("Request Body", "application/json", requestBody);
        });

        // === WHEN ===
        Allure.step("Отправка POST-запроса на /api/users/register", () -> {
            given()
                    .contentType(ContentType.JSON)
                    .body(requestBody)
            .when()
                    .post("/api/users/register")
            .then()
                    .statusCode(201)
                    .body("id", notNullValue())
                    .body("email", equalTo("test@example.com"));
        });

        // === THEN ===
        Allure.step("Проверка состояния базы данных", () -> {
            Optional<User> userOptional = userRepository.findByEmail("test@example.com");
            assertThat(userOptional).isPresent();
            assertThat(userOptional.get().getPassword()).isEqualTo("password123");
        });

        Allure.step("Проверка сообщения в Kafka", () -> {
            try (KafkaConsumer<String, String> consumer = createKafkaConsumer()) {
                consumer.subscribe(Collections.singletonList("user-registered"));

                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(10));

                assertThat(records.count()).isEqualTo(1);
                ConsumerRecord<String, String> record = records.iterator().next();
                assertThat(record.value()).contains("User registered with email: test@example.com");
                Allure.addAttachment("Received Kafka Message", "text/plain", record.value());
            }
        });
    }

    private KafkaConsumer<String, String> createKafkaConsumer() {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-group",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
        );
        return new KafkaConsumer<>(props);
    }

    static class Initializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {
        @Override
        public void initialize(ConfigurableApplicationContext applicationContext) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(
                    applicationContext,
                    "spring.datasource.url=" + postgres.getJdbcUrl(),
                    "spring.datasource.username=" + postgres.getUsername(),
                    "spring.datasource.password=" + postgres.getPassword(),
                    "spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers()
            );
        }
    }
}