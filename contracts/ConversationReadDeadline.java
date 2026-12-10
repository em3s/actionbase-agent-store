import com.fasterxml.jackson.databind.node.TextNode;
import com.kakao.actionbase.agentstore.ConversationRead;
import com.kakao.actionbase.agentstore.ConversationSources;
import com.kakao.actionbase.agentstore.ConversationTurn;
import com.kakao.actionbase.agentstore.HttpFailure;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Tests deadline branches with controllable readers and no external services. */
class ConversationReadDeadline {
    private static final Map<String, String> WINDOW = Map.of("limit", "2", "throughTurn", "2");
    private static final ConversationTurn FIRST = new ConversationTurn("event-1", 1, TextNode.valueOf("a"));
    private static final ConversationTurn SECOND = new ConversationTurn("event-2", 2, TextNode.valueOf("b"));

    public static void main(String[] args) throws Exception {
        concurrentMerge();
        slateTimeout(true);
        slateTimeout(false);
        System.out.println("Conversation read concurrency and SlateDB deadline contract passed");
    }

    private static ConversationSources readers(
        Supplier<List<ConversationTurn>> hot,
        Supplier<List<ConversationTurn>> cold
    ) {
        return new ConversationSources() {
            @Override public List<ConversationTurn> readHot(long member, long start, long end) {
                checkWindow(member, start, end);
                return hot.get();
            }

            @Override public List<ConversationTurn> readDurable(long member, long start, long end) {
                checkWindow(member, start, end);
                return cold.get();
            }

            @Override public void close() {}
        };
    }

    private static void checkWindow(long member, long start, long end) {
        require(member == 42 && start == 1 && end == 2, "both readers must receive the same member and window");
    }

    private static void concurrentMerge() {
        CountDownLatch hotStarted = new CountDownLatch(1);
        CountDownLatch coldStarted = new CountDownLatch(1);
        try (ConversationRead read = new ConversationRead(readers(
            () -> {
                hotStarted.countDown();
                await(coldStarted);
                return List.of(SECOND);
            },
            () -> {
                coldStarted.countDown();
                await(hotStarted);
                return List.of(FIRST);
            }
        ))) {
            require(read.read("42", WINDOW).get("turns").equals(List.of(FIRST, SECOND)),
                "both reads must run concurrently and merge in turn order");
        }
    }

    private static void slateTimeout(boolean fullHotWindow) {
        CountDownLatch coldCancelled = new CountDownLatch(1);
        CountDownLatch coldBlocked = new CountDownLatch(1);
        List<ConversationTurn> hot = fullHotWindow ? List.of(FIRST, SECOND) : List.of(FIRST);
        try (ConversationRead read = new ConversationRead(readers(
            () -> hot,
            () -> {
                try {
                    coldBlocked.await();
                    throw new AssertionError("the cold fixture must not complete");
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                    coldCancelled.countDown();
                    return List.of();
                }
            }
        ))) {
            if (fullHotWindow) {
                require(read.read("42", WINDOW).get("turns").equals(hot),
                    "a complete Redis window must survive a SlateDB timeout");
            } else {
                try {
                    read.read("42", WINDOW);
                    throw new AssertionError("an incomplete Redis window must fail on SlateDB timeout");
                } catch (HttpFailure failure) {
                    require(failure.getStatus() == 503
                        && failure.getMessage().equals("Recent turns are temporarily incomplete"),
                        "expected a retryable incomplete-window error");
                }
            }
            await(coldCancelled);
        } finally {
            coldBlocked.countDown();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            require(latch.await(2, TimeUnit.SECONDS), "expected reader synchronization or cancellation");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError("reader synchronization interrupted", failure);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
