package com.example.sdet.e2e;

import com.example.sdet.model.User;
import com.example.sdet.repository.UserRepository;
import com.microsoft.playwright.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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

import java.util.Optional;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThat;


@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@ContextConfiguration(initializers = UserRegistrationE2ETest.Initializer.class)
public class UserRegistrationE2ETest {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine");

    @Container
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.3.0"));

    @LocalServerPort
    private Integer port;

    @Autowired
    private UserRepository userRepository;

    @ParameterizedTest
    @ValueSource(strings = {"chromium", "firefox"})
    void shouldRegisterUserThroughUI(String browserName) {
        try (Playwright playwright = Playwright.create()) {
            BrowserType browserType;
            switch (browserName) {
                case "firefox":
                    browserType = playwright.firefox();
                    break;
                case "webkit":
                    browserType = playwright.webkit();
                    break;
                default:
                    browserType = playwright.chromium();
                    break;
            }
            try (Browser browser = browserType.launch(new BrowserType.LaunchOptions().setHeadless(true))) {
                BrowserContext context = browser.newContext();
                Page page = context.newPage();

                // === GIVEN (Дано) ===
                String userEmail = "ui-user-" + browserName + "@example.com";
                String userPassword = "securePassword123";

                // === WHEN (Когда) ===
                // 1. Открываем страницу
                page.navigate("http://localhost:" + port);

                // 2. Заполняем форму
                page.fill("#email", userEmail);
                page.fill("#password", userPassword);

                // 3. Нажимаем кнопку
                page.click("button[type='submit']");

                // === THEN (Тогда) ===
                // 4. Проверка №1: На странице появился текст об успехе
                Locator message = page.locator("#message");
                assertThat(message).containsText("successfully registered");
                assertThat(message).hasClass("success");

                // 5. Проверка №2: Пользователь действительно появился в базе данных
                Optional<User> userOptional = userRepository.findByEmail(userEmail);
                assertThat(userOptional).isPresent();
                assertThat(userOptional.get().getPassword()).isEqualTo(userPassword);
            }
        }
    }

    // Класс-инициализатор для проброса адресов контейнеров в Spring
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