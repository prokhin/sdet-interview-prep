package com.example.sdet.controller;

import com.example.sdet.model.User;
import com.example.sdet.service.UserService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/users")
public class UserController {

    private final UserService userService;

    // Внедряем наш UserService
    public UserController(UserService userService) {
        this.userService = userService;
    }

    /**
     * Эндпоинт для регистрации нового пользователя.
     * Принимает HTTP POST запросы на /api/users/register.
     * @param user Данные пользователя, десериализованные из JSON-тела запроса.
     * @return ResponseEntity с созданным пользователем и статусом 201 CREATED.
     */
    @PostMapping("/register")
    public ResponseEntity<User> register(@RequestBody User user) {
        User registeredUser = userService.registerUser(user);
        return new ResponseEntity<>(registeredUser, HttpStatus.CREATED);
    }
}
