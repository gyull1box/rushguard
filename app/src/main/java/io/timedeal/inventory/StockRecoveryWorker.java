package io.timedeal.inventory;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

@Configuration(proxyBeanMethods=false)
@EnableScheduling
@ConditionalOnProperty(name="stock.recovery.enabled",matchIfMissing=true)
class StockRecoveryWorker {
    private final StockRecovery recovery;

    StockRecoveryWorker(StockRecovery recovery) {
        this.recovery = recovery;
    }

    @Scheduled(fixedDelay=1000)
    void run() {
        recovery.repair();
    }
}
