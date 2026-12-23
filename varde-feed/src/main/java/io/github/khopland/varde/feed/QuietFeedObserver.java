package io.github.khopland.varde.feed;

import io.github.khopland.varde.engine.EngineSupport;

/** An observer that fails neither what it observes nor the observers after it. */
record QuietFeedObserver(FeedObserver observer) implements FeedObserver {

    @Override
    public Scope openPollScope(String feed, String partition, boolean replay) {
        Scope scope = EngineSupport.observed(() -> {}, () -> observer.openPollScope(feed, partition, replay));
        return new Scope() {
            @Override
            public void onError(Throwable error) {
                EngineSupport.observe(() -> scope.onError(error));
            }

            @Override
            public void close() {
                EngineSupport.observe(scope::close);
            }
        };
    }

    @Override
    public void onPollCompleted(Poll poll) {
        EngineSupport.observe(() -> observer.onPollCompleted(poll));
    }
}
