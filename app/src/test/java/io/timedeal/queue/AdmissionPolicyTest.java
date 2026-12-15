package io.timedeal.queue;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

class AdmissionPolicyTest {
    private static final AdmissionPolicy.Signals OK = new AdmissionPolicy.Signals(.25,0,50,0,false,0);

    @Test void hardPressureAndGradualRecovery() {
        for (var pressure : new AdmissionPolicy.Signals[]{
                new AdmissionPolicy.Signals(.75,0,0,0,false,0),
                new AdmissionPolicy.Signals(0,1,0,0,false,0),
                new AdmissionPolicy.Signals(0,0,0,0,true,0)}) {
            var policy = new AdmissionPolicy(50);
            assertEquals(1, policy.tick(pressure));
            for (int n=0;n<3;n++) assertEquals(1, policy.tick(OK));
            assertEquals(11, policy.tick(OK));
            for (int n=0;n<30;n++) policy.tick(OK);
            assertEquals(50, policy.tick(OK));
        }
    }

    @Test void softPressureHalvesAtMostOncePerSecond() {
        for (var signal : new AdmissionPolicy.Signals[]{
                new AdmissionPolicy.Signals(.1,0,501,0,false,0),
                new AdmissionPolicy.Signals(.1,0,100,.2,false,0),
                new AdmissionPolicy.Signals(.1,0,100,0,false,100)}) {
            var policy = new AdmissionPolicy(50);
            for (int n=0;n<4;n++) assertEquals(25, policy.tick(signal));
            assertEquals(12, policy.tick(signal));
            for (int n=0;n<40;n++) policy.tick(signal);
            assertEquals(1, policy.tick(signal));
        }
    }

    @Test void deadbandDoesNotOscillate() {
        var policy = new AdmissionPolicy(10);
        policy.tick(new AdmissionPolicy.Signals(0,0,700,0,false,0));
        for (int n=0;n<12;n++)
            assertEquals(5, policy.tick(new AdmissionPolicy.Signals(.6,0,400,.15,false,60)));
    }
}
