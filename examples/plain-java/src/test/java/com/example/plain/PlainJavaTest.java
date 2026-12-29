package com.example.plain;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PlainJavaTest {

    /** A Postgres and a running Varde for each test. Tasks run when the test says so. */
    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing()
        .configure(varde -> varde.codecs(new JacksonPayloadCodecs(new JsonMapper())).handler(new WelcomeMail()).handler(new Trial()));

    Signups signups;

    @BeforeEach
    void createTable() throws SQLException {
        Signups.createTable(ext.dataSource());
        signups = new Signups(ext.dataSource(), ext.varde());
    }

    @Test
    void aCustomerIsWelcomedOnce() throws SQLException {
        assertThat(signups.signUp("ada@example.com")).isTrue();
        assertThat(signups.signUp("ada@example.com")).isFalse();
        ext.tester().assertPushed(WelcomeMail.TOPIC, 1);
        assertThat(welcomed("ada@example.com")).isFalse();

        ext.tester().drain(WelcomeMail.TOPIC);
        assertThat(welcomed("ada@example.com")).isTrue();
    }

    @Test
    void aMailThatFailsIsSentAgain() throws SQLException {
        signups.signUp("ada@example.com");
        ext.tester().failNext(WelcomeMail.TOPIC, 2);

        ext.tester().drain(WelcomeMail.TOPIC); // doesn't wait for the retries, but moves the clock
        assertThat(ext.tester().assertSucceeded(WelcomeMail.TOPIC, "ada@example.com").failures()).isEqualTo(2);
        assertThat(welcomed("ada@example.com")).isTrue();
    }

    @Test
    void noMailWithoutACustomer() throws SQLException {
        try (Connection conn = ext.dataSource().getConnection(); Statement statement = conn.createStatement()) {
            // Fails when the transaction commits, after the push
            statement.execute("ALTER TABLE customer ADD ref text DEFAULT 'none' REFERENCES customer DEFERRABLE INITIALLY DEFERRED");
        }
        assertThatThrownBy(() -> signups.signUp("ada@example.com")).isInstanceOf(SQLException.class);

        assertThat(ext.varde().admin().topic(WelcomeMail.TOPIC).stats().ready()).isZero();
    }

    @Test
    void aTrialEndsWhenTheCustomerPays() throws SQLException {
        signups.signUp("ada@example.com");
        ext.tester().drain(Trial.TOPIC); // it waits now
        ext.tester().assertPushed(WelcomeMail.TOPIC, 1);

        assertThat(signups.pay("ada@example.com", "Pro")).isTrue();
        ext.tester().drain(Trial.TOPIC);
        assertThat(ext.tester().pushedPayloads(WelcomeMail.TOPIC)).last().isEqualTo(new WelcomeMail.Mail("Thank you for choosing Pro"));
    }

    @Test
    void aTrialEndsByItself() throws SQLException {
        signups.signUp("ada@example.com");
        ext.tester().drain(Trial.TOPIC);
        ext.advanceClock(Trial.LENGTH.plusSeconds(1));
        ext.tester().drain(Trial.TOPIC);
        assertThat(ext.tester().pushedPayloads(WelcomeMail.TOPIC)).last().isEqualTo(new WelcomeMail.Mail("Your trial has ended"));

        assertThat(signups.pay("ada@example.com", "Pro")).isFalse();
    }

    private boolean welcomed(String email) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement query = conn.prepareStatement("SELECT welcomed_at IS NOT NULL FROM customer WHERE email = ?")) {
            query.setString(1, email);
            try (ResultSet row = query.executeQuery()) {
                return row.next() && row.getBoolean(1);
            }
        }
    }
}
