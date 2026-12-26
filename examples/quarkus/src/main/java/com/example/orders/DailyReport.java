package com.example.orders;

import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.quarkus.VardeScheduled;

import io.quarkus.logging.Log;
import jakarta.inject.Singleton;

/** Runs once a day, on one of the nodes. */
@Singleton
public class DailyReport {

    private final List<Long> reports = new CopyOnWriteArrayList<>();
    private final OrderStore orders;

    DailyReport(OrderStore orders) {
        this.orders = orders;
    }

    public List<Long> reports() {
        return reports;
    }

    @VardeScheduled(name = "daily-report", cron = "0 7 * * *", zone = "Europe/Oslo")
    void report() throws SQLException {
        long count = orders.count();
        Log.infof("%d orders so far", count);
        reports.add(count);
    }
}
