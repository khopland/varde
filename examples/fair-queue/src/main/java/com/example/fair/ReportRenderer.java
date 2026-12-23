package com.example.fair;

import org.springframework.stereotype.Component;

/** Stands in for the slow part. */
@Component
class ReportRenderer {

    void render(String customer, long report) throws InterruptedException {
        Thread.sleep(250);
    }
}
