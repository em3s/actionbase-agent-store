import com.fasterxml.jackson.databind.ObjectMapper;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.StreamEntryID;

import java.net.URI;
import java.util.Map;

/** Inspects or expires only the conversation stream owned by a test run. */
class InspectConversationCache {
    public static void main(String[] args) throws Exception {
        var json = new ObjectMapper();
        var prefix = System.getenv("ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX");
        if (prefix == null || !prefix.matches("conversation_write_contract:[0-9a-f]{12}")) {
            throw new IllegalArgumentException("Expected an isolated conversation write test key prefix");
        }
        var key = prefix + ":member:" + Long.parseLong(args[1]);
        var uri = URI.create(System.getenv("ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"));
        try (var redis = new JedisPooled(uri)) {
            var result = switch (args[0]) {
                case "inspect" -> {
                    var entries = json.createArrayNode();
                    for (var entry : redis.xrange(key, StreamEntryID.MINIMUM_ID, StreamEntryID.MAXIMUM_ID)) {
                        entries.addObject().put("id", entry.getID().toString())
                            .set("event", json.readTree(entry.getFields().get("event")));
                    }
                    yield Map.of("ttl", redis.ttl(key), "entries", entries);
                }
                case "age" -> redis.expire(key, 120);
                case "clear" -> redis.del(key);
                default -> throw new IllegalArgumentException("Unknown cache fixture action");
            };
            System.out.println(json.writeValueAsString(result));
        }
    }
}
