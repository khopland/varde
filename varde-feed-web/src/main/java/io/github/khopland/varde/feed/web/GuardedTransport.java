package io.github.khopland.varde.feed.web;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpTimeoutException;
import java.time.Duration;

/**
 * A client that was given to a source, held to what the source needs whatever the client does itself: an answer in time,
 * and a body that can be left before its end. Both work by an interrupt, which ends what waits for the network on a
 * virtual thread, as feeds are read on.
 */
record GuardedTransport(HttpTransport client) implements HttpTransport {

    @Override
    public Response send(Request request) throws IOException, InterruptedException {
        Duration timeout = request.timeout();
        if (timeout == null) {
            return guarded(client.send(request));
        }
        Alarm alarm = new Alarm(Thread.currentThread());
        Thread clock = Thread.ofVirtual().name("varde-http-timeout").start(() -> alarm.ringAfter(timeout));
        try {
            return guarded(client.send(request));
        } catch (Exception e) {
            if (!alarm.stop()) {
                throw e;
            }
            HttpTimeoutException late = new HttpTimeoutException(request + " wasn't answered in " + timeout);
            late.initCause(e);
            throw late;
        } finally {
            alarm.stop();
            clock.interrupt();
        }
    }

    private static Response guarded(Response response) {
        return new Response(response.status(), response.headers(), new Body(response.body()));
    }

    /** Interrupts a thread, unless it is stopped first. */
    private static final class Alarm {
        private final Thread sleeper;
        private boolean stopped;
        private boolean rang;

        Alarm(Thread sleeper) {
            this.sleeper = sleeper;
        }

        void ringAfter(Duration time) {
            try {
                Thread.sleep(time);
            } catch (InterruptedException e) {
                return; // stopped
            }
            synchronized (this) {
                if (!stopped) {
                    rang = true;
                    sleeper.interrupt();
                }
            }
        }

        /** Returns whether it rang. The thread isn't interrupted by it any more after this. */
        synchronized boolean stop() {
            if (rang && !stopped) {
                Thread.interrupted();
            }
            stopped = true;
            return rang;
        }
    }

    /** Many clients read a body to its end when it is closed, to use the connection again. Not one that may have no end. */
    private static final class Body extends FilterInputStream {
        private boolean ended;
        private boolean closed;

        Body(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            int next = in.read();
            ended |= next < 0;
            return next;
        }

        @Override
        public int read(byte[] bytes, int from, int length) throws IOException {
            int read = in.read(bytes, from, length);
            ended |= read < 0;
            return read;
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            if (ended) {
                in.close();
                return;
            }
            boolean interrupted = Thread.interrupted();
            Thread.currentThread().interrupt();
            try {
                in.close();
            } catch (IOException | RuntimeException e) {
                // It was reading the rest, which nobody wants
            } finally {
                if (!interrupted) {
                    Thread.interrupted();
                }
            }
        }
    }
}
