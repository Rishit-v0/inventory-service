package com.rishit.inventory.exception;

public class DuplicateMessageException extends RuntimeException {
    public DuplicateMessageException(String messageId) {
        super("Message already processed: " + messageId);
    }
}
