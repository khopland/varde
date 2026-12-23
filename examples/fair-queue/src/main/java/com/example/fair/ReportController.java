package com.example.fair;

import java.util.List;

import io.github.khopland.varde.Varde;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/reports")
public class ReportController {

    /** What a customer has ordered and got, and the longest that a report of theirs has taken from order to ready. */
    public record Customer(String customer, int ordered, int ready, double longestSeconds) {}

    private final JdbcTemplate jdbc;
    private final Varde varde;

    public ReportController(JdbcTemplate jdbc, Varde varde) {
        this.jdbc = jdbc;
        this.varde = varde;
    }

    /** The reports and their tasks are committed together. */
    @PostMapping("/{customer}")
    @ResponseStatus(HttpStatus.ACCEPTED)
    @Transactional
    public void order(@PathVariable String customer, @RequestParam(defaultValue = "1") int count) {
        List<Long> ids = jdbc.queryForList(
            "INSERT INTO report (customer) SELECT ? FROM generate_series(1, ?) RETURNING id", Long.class, customer, count);
        varde.pushAll(ids.stream().map(id -> Reports.draft(id, customer)).toList());
    }

    @GetMapping
    public List<Customer> customers() {
        return jdbc.query("""
            SELECT customer, count(*) AS ordered, count(ready_at) AS ready,
                round(extract(epoch FROM max(coalesce(ready_at, now()) - ordered_at)), 1) AS longest_seconds
            FROM report GROUP BY customer ORDER BY ordered DESC, customer""",
            (row, _) -> new Customer(row.getString("customer"), row.getInt("ordered"), row.getInt("ready"),
                row.getDouble("longest_seconds")));
    }
}
