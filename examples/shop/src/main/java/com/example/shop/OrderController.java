package com.example.shop;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

import com.example.shop.OrderFlow.Order;
import io.github.khopland.varde.workflow.VardeWorkflows;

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
    private final VardeWorkflows workflows;

    public OrderController(JdbcTemplate jdbc, VardeWorkflows workflows) {
        this.jdbc = jdbc;
        this.workflows = workflows;
    }

    /** The order and the start of its workflow are committed together, or neither is. */
    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    @Transactional
    public Order place(@RequestBody Request request) {
        Order order = new Order(UUID.randomUUID().toString(), request.product(), request.email(), request.cents());
        jdbc.update("INSERT INTO orders (id, product, email, cents, status) VALUES (?, ?, ?, ?, 'PLACED')",
            order.id(), order.product(), order.email(), order.cents());
        workflows.start(OrderFlow.class, order.id(), order);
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
        return Map.of("order", jdbc.queryForMap("SELECT * FROM orders WHERE id = ?", id),
            "workflow", workflows.run(OrderFlow.class, id).orElseThrow().status());
    }

    @PostMapping("/{id}/cancel")
    public Map<String, Object> cancel(@PathVariable String id) {
        return Map.of("cancelling", workflows.run(OrderFlow.class, id).orElseThrow().cancel("The customer changed their mind"));
    }
}
