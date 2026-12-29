package com.example.plain;

import java.sql.SQLException;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import tools.jackson.databind.json.JsonMapper;

/** Signs up the e-mail addresses it is given, and then sends welcome mails until it is stopped. */
public final class PlainJava {

    public static void main(String[] emails) throws SQLException, InterruptedException {
        HikariDataSource database = new HikariDataSource();
        database.setJdbcUrl(System.getenv().getOrDefault("DATABASE_URL",
            "jdbc:postgresql://localhost:5434/plain?user=plain&password=plain"));
        Signups.createTable(database);

        Varde varde = Varde.builder(database)
            .codecs(new JacksonPayloadCodecs(new JsonMapper())) // stores payloads as JSON
            .handler(new WelcomeMail())
            .handler(new Trial())
            .build();
        // On Ctrl+C or a SIGTERM: claims nothing more, lets the mails it is sending finish, and closes the pool after that
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            varde.close();
            database.close();
        }));
        varde.start(); // creates Varde's tables too

        Signups signups = new Signups(database, varde);
        for (String email : emails) {
            System.out.println(email + (signups.signUp(email) ? " is signed up" : " was signed up already"));
        }

        // Varde's threads are virtual, and virtual threads don't keep a program running: without this, it would end here. A
        // web server or anything else with a thread of its own does the same job
        Thread.currentThread().join();
    }

    private PlainJava() {}
}
