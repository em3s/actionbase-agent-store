import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kakao.actionbase.agentstore.ExternalStorageKt;
import com.kakao.actionbase.agentstore.ConversationIngressKt;
import com.kakao.actionbase.agentstore.AgentStoreStorage;
import com.kakao.actionbase.agentstore.StorageRow;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.StreamEntryID;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Test-only seeding for the Redis Stream and SlateDB conversation read formats. */
class SeedConversation {
    public static void main(String[] args) throws Exception {
        ObjectMapper json = new ObjectMapper();
        JsonNode fixture = json.readTree(System.in);
        String prefix = System.getenv("ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX");
        String redisUri = System.getenv("ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI");
        byte[] range = "conversation\0".getBytes(StandardCharsets.UTF_8);

        if (!fixture.get("hot").isEmpty()) {
            try (JedisPooled redis = new JedisPooled(URI.create(redisUri))) {
                for (JsonNode record : fixture.get("hot")) {
                    long member = record.get("memberId").longValue();
                    long turn = record.get("turnNumber").longValue();
                    String key = prefix + ":member:" + member;
                    redis.xadd(key, new StreamEntryID(turn, 1), Map.of("event", json.writeValueAsString(record)));
                    redis.expire(key, 3600);
                }
            }
        }
        String mode = args.length == 0 ? "slatedb" : args[0];
        try (AgentStoreStorage storage = ExternalStorageKt.createStorage(mode)) {
            List<StorageRow> rows = new ArrayList<>();
            for (JsonNode record : fixture.get("cold")) {
                byte[] key = ByteBuffer.allocate(range.length + 2 * Long.BYTES)
                    .put(range).putLong(record.get("memberId").longValue())
                    .putLong(record.get("turnNumber").longValue()).array();
                rows.add(new StorageRow(key, json.writeValueAsBytes(record)));
            }
            if (!rows.isEmpty()) storage.write(rows, List.of());
            if (fixture.has("indexed")) {
                ConversationIngressKt.applyRelayTurns(json.writeValueAsBytes(fixture.get("indexed")), storage);
            }
        }
    }
}
