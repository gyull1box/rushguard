package io.timedeal.queue;

/** One evaluation per 250 ms. No remote calls or wall clock in the policy. */
final class AdmissionPolicy {
    record Signals(double poolUsage, int waiting, long p95Ms, double pgFailureRate,
                   boolean circuitOpen, long backlog) {}

    private final int maximum;
    private int rate;
    private int healthy;
    private int cooldown;

    AdmissionPolicy(int maximum) {
        if (maximum < 1) throw new IllegalArgumentException("Invalid maximum");
        rate = this.maximum = maximum;
    }

    int tick(Signals s) {
        if (cooldown > 0) cooldown--;
        if (s.waiting > 0 || s.poolUsage >= .75 || s.circuitOpen) {
            rate = 1;
            healthy = 0;
            cooldown = 4;
        } else if (s.p95Ms > 500 || s.pgFailureRate >= .20 || s.backlog >= 100) {
            healthy = 0;
            if (cooldown == 0) {
                rate = Math.max(1, rate / 2);
                cooldown = 4;
            }
        } else if (s.poolUsage <= .5 && s.p95Ms <= 300 && s.pgFailureRate < .10 && s.backlog <= 50) {
            if (++healthy >= 4) {
                rate = Math.min(maximum, rate + Math.max(1, maximum / 5));
                healthy = 0;
            }
        } else {
            healthy = 0;
        }
        return rate;
    }
}
