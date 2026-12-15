package io.timedeal;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.redisson.api.RScript;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.core.io.ClassPathResource;

public class Lua {
    private final RScript redis;
    private final String script;

    public Lua(RedissonClient client, String file) throws IOException {
        redis = client.getScript(StringCodec.INSTANCE);
        script = new ClassPathResource("lua/" + file).getContentAsString(StandardCharsets.UTF_8);
    }

    public String run(List<Object> keys, String... args) {
        return redis.eval(RScript.Mode.READ_WRITE, script, RScript.ReturnType.VALUE, keys, (Object[]) args);
    }

    public static String prefix(long deal) {
        return "deal:{" + deal + "}:";
    }
}
