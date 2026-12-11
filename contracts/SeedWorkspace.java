import com.kakao.actionbase.agentstore.ExternalStorageKt;
import com.kakao.actionbase.agentstore.AgentStoreStorage;
import com.kakao.actionbase.agentstore.StorageRow;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Test-only legacy workspace row from the pre-table layout. */
class SeedWorkspace {
    public static void main(String[] args) throws Exception {
        long member = Long.parseLong(args[1]);
        byte[] prefix = "agent-workspace\0".getBytes(StandardCharsets.UTF_8);
        byte[] key = ByteBuffer.allocate(prefix.length + Long.BYTES).put(prefix).putLong(member).array();
        byte[] value = """
            {"revision":7,"files":{"MEMORY.md":"migrated memory","USER.md":""}}
            """.getBytes(StandardCharsets.UTF_8);
        try (AgentStoreStorage storage = ExternalStorageKt.createStorage(args[0])) {
            storage.write(List.of(new StorageRow(key, value)), List.of());
        }
    }
}
