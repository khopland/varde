package com.example.quickstart;

import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderService orders;
    private final JdbcTemplate jdbc;

    public OrderController(OrderService orders, JdbcTemplate jdbc) {
        this.orders = orders;
        this.jdbc = jdbc;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public void place(@RequestBody OrderPlaced order) {
        orders.placeOrder(order);
    }

    @GetMapping("/{id}")
    public Map<String, Object> show(@PathVariable String id) {
        return jdbc.queryForMap("SELECT * FROM orders WHERE id = ?", id);
    }
}
