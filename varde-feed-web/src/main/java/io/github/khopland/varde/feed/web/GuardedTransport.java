package io.github.khopland.varde.feed.web;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpTimeoutException;

import org.jspecify.annotations.Nullable;

/**
 * An HTTP client held to what a source needs whatever the client does itself: an answer that is read in time, and a body
 * that can be left before its end. Both work by an interrupt, which ends what waits for the network on a virtual thread, as
 * feeds are read on.
 */
record GuardedTransport(HttpTransport client) implements HttpTransport {

    @Override
    public Response send(Request request) throws IOException, InterruptedException {
        Deadline deadline = new Deadline(request);
        try {
            Response response = deadline.within(() -> client.send(request));
            return new Response(response.status(), response.headers(), new Body(response.body(), deadline));
        } catch (Throwable t) {
            deadline.stop();
            throw t;
        }
    }

    @FunctionalInterface
    private interface Call<T, X extends Exception> {
        T call() throws IOException, X;
    }

    /** When the answer to a request must have been read. It interrupts only a call that waits for the client by then. */
    private static final class Deadline {
        private final Request request;
        private final @Nullable Thread clock;
        // Guarded by this
        private @Nullable Thread waiting;
        private boolean passed;

        Deadline(Request request) {
            this.request = request;
            this.clock = request.timeout() == null ? null : Thread.ofVirtual().name("varde-http-timeout").start(this::pass);
        }

        private void pass() {
            try {
                Thread.sleep(request.timeout());
            } catch (InterruptedException e) {
                return; // stopped
            }
            synchronized (this) {
                passed = true;
                if (waiting != null) {
                    waiting.interrupt();
                }
            }
        }

        void stop() {
            if (clock != null) {
                clock.interrupt();
            }
        }

        <T, X extends Exception> T within(Call<T, X> call) throws IOException, X {
            synchronized (this) {
                if (passed) {
                    throw late(null);
                }
                waiting = Thread.currentThread();
            }
            try {
                T result = call.call();
                leave();
                return result;
            } catch (Throwable t) {
                if (leave() && t instanceof Exception) {
                    throw late(t);
                }
                throw t;
            }
        }

        /** Returns whether the deadline passed during the call. The thread doesn't stay interrupted by that. */
        private synchronized boolean leave() {
            waiting = null;
            if (passed) {
                Thread.interrupted();
            }
            return passed;
        }

        private HttpTimeoutException late(@Nullable Throwable cause) {
            HttpTimeoutException late = new HttpTimeoutException(request + " wasn't answered in " + request.timeout());
            late.initCause(cause);
            return late;
        }
    }

    /** Many clients read a body to its end when it is closed, to use the connection again. Not one that may have no end. */
    private static final class Body extends FilterInputStream {
        private final Deadline deadline;
        private boolean ended;
        private boolean closed;

        Body(InputStream in, Deadline deadline) {
            super(in);
            this.deadline = deadline;
        }

        @Override
        public int read() throws IOException {
            int next = deadline.within(in::read);
            ended |= next < 0;
            return next;
        }

        @Override
        public int read(byte[] bytes, int from, int length) throws IOException {
            int read = deadline.within(() -> in.read(bytes, from, length));
            ended |= read < 0;
            return read;
        }

        @Override
        public long skip(long count) throws IOException {
            return deadline.within(() -> in.skip(count));
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            deadline.stop();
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
