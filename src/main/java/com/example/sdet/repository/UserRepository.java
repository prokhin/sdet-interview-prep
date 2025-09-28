package com.example.sdet.repository;

import com.example.sdet.model.User;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

/**
 * Репозиторий для работы с сущностью User.
 * Spring Data JPA автоматически создаст реализацию этого интерфейса.
 */
@Repository
public interface UserRepository extends JpaRepository<User, Long> {

    /**
     * Spring Data JPA автоматически сгенерирует SQL-запрос для этого метода
     * на основе его названия: SELECT * FROM users WHERE email = ?
     * @param email email пользователя
     * @return Optional с пользователем, если он найден
     */
    Optional<User> findByEmail(String email);
}
