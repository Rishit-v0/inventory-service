package com.rishit.inventory.exception;

/**
 * Thrown when the guarded stock UPDATE matched fewer rows than the plan
 * expected, meaning another thread consumed the stock between our unlocked
 * snapshot read and our write.
 *
 * <p>This is an expected, benign outcome under contention, not an error. The
 * transaction rolls back (releasing every lock it held) and the batch is
 * replanned against a fresh snapshot. It is deliberately a RuntimeException so
 * that Spring's transaction interceptor rolls back automatically.
 */
public class StalePlanException extends RuntimeException {

    public StalePlanException(String message) {
        super(message);
    }
}