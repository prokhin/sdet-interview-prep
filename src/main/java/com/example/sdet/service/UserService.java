package com.example.sdet.service;

import com.example.sdet.model.User;
import com.example.sdet.repository.UserRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class UserService {

    private static final Logger log = LoggerFactory.getLogger(UserService.class);
    private static final String USER_REGISTERED_TOPIC = "user-registered";

    private final UserRepository userRepository;
    private final KafkaProducerService kafkaProducerService;

    // Spring внедрит бины UserRepository и KafkaProducerService через конструктор
    public UserService(UserRepository userRepository, KafkaProducerService kafkaProducerService) {
        this.userRepository = userRepository;
        this.kafkaProducerService = kafkaProducerService;
    }

    public User registerUser(User user) {
        log.info("Registering new user with email: {}", user.getEmail());

        // 1. Сохраняем пользователя в базу данных
        User savedUser = userRepository.save(user);
        log.info("User saved with ID: {}", savedUser.getId());

        // 2. Отправляем событие в Kafka
        String message = String.format("User registered with email: %s and ID: %d", savedUser.getEmail(), savedUser.getId());
        kafkaProducerService.sendMessage(USER_REGISTERED_TOPIC, message);

        return savedUser;
    }
}
