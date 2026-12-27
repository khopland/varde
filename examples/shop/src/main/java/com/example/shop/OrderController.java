package com.example.shop;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

import io.github.khopland.varde.Varde;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
public class OrderController {

    public record Request(String product, String email, int cents) {}

    private final JdbcTemplate jdbc;
    private final Varde varde;

    public OrderController(JdbcTemplate jdbc, Varde varde) {
        this.jdbc = jdbc;
        this.varde = varde;
    }

    /** The order, the piece from the stock and the task that charges for it are committed together, or none of them is. */
    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    @Transactional
    public Order place(@RequestBody Request request) {
        Order order = new Order(UUID.randomUUID().toString(), request.product(), request.email(), request.cents());
        boolean reserved = jdbc.update("UPDATE stock SET pieces = pieces - 1 WHERE product = ? AND pieces > 0", order.product()) == 1;
        jdbc.update("INSERT INTO orders (id, product, email, cents, status) VALUES (?, ?, ?, ?, ?)",
            order.id(), order.product(), order.email(), order.cents(), reserved ? "RESERVED" : "SOLD_OUT");
        if (reserved) {
            varde.push(Checkout.class, order.id(), order);
        }
        return order;
    }

    /** Places many orders, to have something to look at. One in twenty is too expensive for its card. */
    @PostMapping("/many")
    @ResponseStatus(HttpStatus.ACCEPTED)
    @Transactional
    public List<String> placeMany(@RequestParam(defaultValue = "200") int count) {
        return IntStream.range(0, count)
            .mapToObj(i -> place(new Request("kettle", "customer-" + i + "@example.com", i % 20 == 19 ? 200_000 : 4_900)).id())
            .toList();
    }

    @GetMapping("/{id}")
    public Map<String, Object> show(@PathVariable String id) {
        return jdbc.queryForMap("SELECT * FROM orders WHERE id = ?", id);
    }
}
