package io.timedeal.queue;

import io.timedeal.Lua;
import java.io.IOException;
import java.util.List;
import java.util.UUID;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class WaitingQueue {
    public record Ticket(int position, UUID admissionId) {}
    private final Lua queue;
    private final Lua token;
    private final String capacity, rate, ttl, polls;

    public WaitingQueue(RedissonClient redis, @Value("${deal.queue.capacity}") int capacity,
            @Value("${deal.queue.permits-per-second}") int rate,
            @Value("${deal.queue.ttl-ms}") int ttl, @Value("${deal.queue.polls-per-second}") int polls)
            throws IOException {
        if (capacity < 1 || rate < 1 || ttl < 1 || ttl > 86400000 || polls < 1)
            throw new IllegalArgumentException("Invalid queue limits");
        this.capacity = Integer.toString(capacity);
        this.rate = Integer.toString(rate);
        this.ttl = Integer.toString(ttl);
        this.polls = Integer.toString(polls);
        queue = new Lua(redis, "queue.lua");
        token = new Lua(redis, "token.lua");
    }

    public Ticket join(long deal, long buyer) {
        String p = Lua.prefix(deal);
        String result = queue.run(List.of(p+"waiting", p+"sequence", p+"active", p+"tokens",
                p+"budget", p+"rate:"+buyer), Long.toString(buyer), UUID.randomUUID().toString(),
                capacity, rate, ttl, polls);
        if (result.equals("LIMIT")) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
        if (result.startsWith("WAIT:")) return new Ticket(Integer.parseInt(result.substring(5)), null);
        return new Ticket(0, UUID.fromString(result.substring(5)));
    }

    public boolean valid(long deal, long buyer, UUID id) {
        return "VALID".equals(action(deal, buyer, id, "check"));
    }

    public void finish(long deal, long buyer, UUID id) {
        action(deal, buyer, id, "finish");
    }

    private String action(long deal, long buyer, UUID id, String op) {
        String p = Lua.prefix(deal);
        return token.run(List.of(p+"active", p+"tokens"), Long.toString(buyer), id.toString(), op);
    }
}
