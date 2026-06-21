/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.streammanager;

import java.io.Serializable;

public class DeliveryResult implements Serializable {
    private static final long serialVersionUID = 1L;

    private final DeliveryTarget target;
    private final boolean success;
    private final int retryCount;
    private final long latencyMs;
    private final long timestamp;
    private final String errorMessage;

    private DeliveryResult(Builder builder) {
        this.target = builder.target;
        this.success = builder.success;
        this.retryCount = builder.retryCount;
        this.latencyMs = builder.latencyMs;
        this.timestamp = builder.timestamp;
        this.errorMessage = builder.errorMessage;
    }

    public static DeliveryResult success(DeliveryTarget target, int retryCount, long latencyMs) {
        return new Builder()
                .target(target)
                .success(true)
                .retryCount(retryCount)
                .latencyMs(latencyMs)
                .timestamp(System.currentTimeMillis())
                .build();
    }

    public static DeliveryResult failure(DeliveryTarget target, int retryCount, long latencyMs, String errorMessage) {
        return new Builder()
                .target(target)
                .success(false)
                .retryCount(retryCount)
                .latencyMs(latencyMs)
                .timestamp(System.currentTimeMillis())
                .errorMessage(errorMessage)
                .build();
    }

    public DeliveryTarget getTarget() {
        return target;
    }

    public boolean isSuccess() {
        return success;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public long getLatencyMs() {
        return latencyMs;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public static class Builder {
        private DeliveryTarget target;
        private boolean success;
        private int retryCount;
        private long latencyMs;
        private long timestamp;
        private String errorMessage;

        public Builder target(DeliveryTarget target) {
            this.target = target;
            return this;
        }

        public Builder success(boolean success) {
            this.success = success;
            return this;
        }

        public Builder retryCount(int retryCount) {
            this.retryCount = retryCount;
            return this;
        }

        public Builder latencyMs(long latencyMs) {
            this.latencyMs = latencyMs;
            return this;
        }

        public Builder timestamp(long timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder errorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
            return this;
        }

        public DeliveryResult build() {
            return new DeliveryResult(this);
        }
    }
}
