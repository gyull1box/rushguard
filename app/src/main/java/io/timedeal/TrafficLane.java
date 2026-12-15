package io.timedeal;

/** Process role, never selected by a buyer header. */
public enum TrafficLane {
    FLASH, REGULAR, SHARED;

    public boolean accepts(boolean regular) {
        return this == SHARED || regular == (this == REGULAR);
    }
}
