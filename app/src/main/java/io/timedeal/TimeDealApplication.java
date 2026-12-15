package io.timedeal;

import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class TimeDealApplication {
    public static void main(String[] args) {
        SpringApplication.run(TimeDealApplication.class, args);
    }

    @Bean
    TrafficLane trafficLane(@Value("${traffic.lane:FLASH}") TrafficLane lane) {
        return lane;
    }

    @Bean(destroyMethod = "shutdown")
    RedissonClient redis(@Value("${deal.redis}") String address) {
        Config config = new Config();
        config.useSingleServer().setAddress(address).setConnectionMinimumIdleSize(2)
                .setConnectionPoolSize(32).setTimeout(1500).setRetryAttempts(0);
        return Redisson.create(config);
    }
}
