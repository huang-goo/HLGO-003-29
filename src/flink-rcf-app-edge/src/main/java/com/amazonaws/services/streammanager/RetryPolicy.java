/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.streammanager;

import java.io.Serializable;

public class RetryPolicy implements Serializable {
    private static final long serialVersionUID = 1L;

    private final int maxRetries;
    private final long initialBackoffMs;
    private final double backoffMultiplier;
    private final long maxBackoffMs;

    public RetryPolicy(int maxRetries, long initialBackoffMs, double backoffMultiplier, long maxBackoffMs) {
        this.maxRetries = maxRetries;
        this.initialBackoffMs = initialBackoffMs;
        this.backoffMultiplier = backoffMultiplier;
        this.maxBackoffMs = maxBackoffMs;
    }

    public static RetryPolicy defaultPolicy() {
        return new RetryPolicy(3, 100, 2.0, 5000);
    }

    public static RetryPolicy noRetry() {
        return new RetryPolicy(0, 0, 1.0, 0);
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public long getBackoffMs(int attempt) {
        if (attempt <= 0) {
            return 0;
        }
        long backoff = (long) (initialBackoffMs * Math.pow(backoffMultiplier, attempt - 1));
        return Math.min(backoff, maxBackoffMs);
    }

    public boolean shouldRetry(int attempt) {
        return attempt < maxRetries;
    }
}
