/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.streammanager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.concurrent.atomic.AtomicLong;

public class DeliveryStatistics implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(DeliveryStatistics.class);

    private final DeliveryTarget target;
    private final AtomicLong totalAttempts = new AtomicLong(0);
    private final AtomicLong successCount = new AtomicLong(0);
    private final AtomicLong failureCount = new AtomicLong(0);
    private final AtomicLong totalRetryCount = new AtomicLong(0);
    private final AtomicLong totalLatencyMs = new AtomicLong(0);
    private final AtomicLong lastSuccessTimestamp = new AtomicLong(0);
    private final AtomicLong lastFailureTimestamp = new AtomicLong(0);

    public DeliveryStatistics(DeliveryTarget target) {
        this.target = target;
    }

    public void record(DeliveryResult result) {
        totalAttempts.incrementAndGet();
        totalRetryCount.addAndGet(result.getRetryCount());
        totalLatencyMs.addAndGet(result.getLatencyMs());

        if (result.isSuccess()) {
            successCount.incrementAndGet();
            lastSuccessTimestamp.set(result.getTimestamp());
        } else {
            failureCount.incrementAndGet();
            lastFailureTimestamp.set(result.getTimestamp());
        }

        logStatistics();
    }

    private void logStatistics() {
        long total = totalAttempts.get();
        long success = successCount.get();
        long failure = failureCount.get();
        long retries = totalRetryCount.get();
        double avgLatency = total > 0 ? (double) totalLatencyMs.get() / total : 0;
        double successRate = total > 0 ? (double) success / total * 100 : 0;

        logger.info("[{}] Stats: total={}, success={}, failure={}, retries={}, avgLatency={}ms, successRate={}%",
                target, total, success, failure, retries, String.format("%.2f", avgLatency),
                String.format("%.2f", successRate));
    }

    public DeliveryTarget getTarget() {
        return target;
    }

    public long getTotalAttempts() {
        return totalAttempts.get();
    }

    public long getSuccessCount() {
        return successCount.get();
    }

    public long getFailureCount() {
        return failureCount.get();
    }

    public long getTotalRetryCount() {
        return totalRetryCount.get();
    }

    public double getAverageLatencyMs() {
        long total = totalAttempts.get();
        return total > 0 ? (double) totalLatencyMs.get() / total : 0;
    }

    public double getSuccessRate() {
        long total = totalAttempts.get();
        return total > 0 ? (double) successCount.get() / total * 100 : 0;
    }

    public long getLastSuccessTimestamp() {
        return lastSuccessTimestamp.get();
    }

    public long getLastFailureTimestamp() {
        return lastFailureTimestamp.get();
    }

    public String getSummary() {
        return String.format(
                "Target[%s]: total=%d, success=%d, failure=%d, retries=%d, avgLatency=%.2fms, successRate=%.2f%%",
                target, totalAttempts.get(), successCount.get(), failureCount.get(),
                totalRetryCount.get(), getAverageLatencyMs(), getSuccessRate()
        );
    }
}
