/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.streammanager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.Serializable;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class MultiTargetDispatcher implements Serializable, Closeable {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(MultiTargetDispatcher.class);
    private static final long SHUTDOWN_TIMEOUT_SECONDS = 30;

    private final List<TargetDispatcher> dispatchers;
    private final DispatchRule dispatchRule;
    private final Map<DeliveryTarget, RetryPolicy> retryPolicies;

    private transient Map<DeliveryTarget, ExecutorService> executorServices;
    private transient Map<DeliveryTarget, DeliveryStatistics> statistics;
    private transient volatile boolean initialized;

    public MultiTargetDispatcher(List<TargetDispatcher> dispatchers, DispatchRule dispatchRule) {
        this(dispatchers, dispatchRule, defaultRetryPolicies());
    }

    public MultiTargetDispatcher(List<TargetDispatcher> dispatchers, DispatchRule dispatchRule,
                                  Map<DeliveryTarget, RetryPolicy> retryPolicies) {
        this.dispatchers = dispatchers;
        this.dispatchRule = dispatchRule;
        this.retryPolicies = retryPolicies;
        validateDispatchers();
    }

    private static Map<DeliveryTarget, RetryPolicy> defaultRetryPolicies() {
        Map<DeliveryTarget, RetryPolicy> policies = new EnumMap<>(DeliveryTarget.class);
        policies.put(DeliveryTarget.GREENGRASS, new RetryPolicy(3, 100, 2.0, 5000));
        policies.put(DeliveryTarget.LOCAL_CACHE, new RetryPolicy(2, 50, 1.5, 1000));
        policies.put(DeliveryTarget.KINESIS, new RetryPolicy(3, 200, 2.0, 10000));
        return policies;
    }

    private void validateDispatchers() {
        Set<DeliveryTarget> targets = dispatchers.stream()
                .map(TargetDispatcher::getTarget)
                .collect(Collectors.toSet());
        if (targets.size() != dispatchers.size()) {
            throw new IllegalArgumentException("Duplicate target dispatchers found");
        }
    }

    public synchronized void initialize() throws Exception {
        if (initialized) {
            logger.warn("MultiTargetDispatcher already initialized");
            return;
        }

        this.executorServices = new ConcurrentHashMap<>();
        this.statistics = new ConcurrentHashMap<>();

        for (TargetDispatcher dispatcher : dispatchers) {
            DeliveryTarget target = dispatcher.getTarget();

            executorServices.put(target, createSingleThreadExecutor(target));
            statistics.put(target, new DeliveryStatistics(target));

            try {
                dispatcher.initialize();
                logger.info("Successfully initialized dispatcher for target: {}", target);
            } catch (Exception e) {
                logger.error("Failed to initialize dispatcher for target: {}", target, e);
                throw e;
            }
        }

        initialized = true;
        logger.info("MultiTargetDispatcher initialized with {} targets: {}",
                dispatchers.size(),
                dispatchers.stream().map(d -> d.getTarget().name()).collect(Collectors.joining(", ")));
    }

    private ExecutorService createSingleThreadExecutor(DeliveryTarget target) {
        return Executors.newSingleThreadExecutor(new ThreadFactory() {
            private int counter = 0;

            @Override
            public Thread newThread(Runnable r) {
                Thread thread = new Thread(r, String.format("dispatcher-%s-%d", target.name().toLowerCase(), counter++));
                thread.setDaemon(true);
                return thread;
            }
        });
    }

    public List<CompletableFuture<DeliveryResult>> dispatch(String message) {
        if (!initialized) {
            throw new IllegalStateException("MultiTargetDispatcher not initialized");
        }

        Set<DeliveryTarget> targets = dispatchRule.getTargets(message);
        logger.debug("Dispatching message to targets: {}", targets);

        return dispatchers.stream()
                .filter(dispatcher -> targets.contains(dispatcher.getTarget()))
                .map(dispatcher -> submitToDispatcher(dispatcher, message))
                .collect(Collectors.toList());
    }

    private CompletableFuture<DeliveryResult> submitToDispatcher(TargetDispatcher dispatcher, String message) {
        DeliveryTarget target = dispatcher.getTarget();
        ExecutorService executor = executorServices.get(target);
        RetryPolicy retryPolicy = retryPolicies.getOrDefault(target, RetryPolicy.defaultPolicy());

        return CompletableFuture.supplyAsync(() -> {
            try {
                DeliveryResult result = dispatcher.deliver(message, retryPolicy);
                statistics.get(target).record(result);
                return result;
            } catch (Exception e) {
                logger.error("Unexpected exception delivering to target: {}", target, e);
                DeliveryResult result = DeliveryResult.failure(target, 0, 0,
                        "Unexpected error: " + e.getMessage());
                statistics.get(target).record(result);
                return result;
            }
        }, executor);
    }

    public void waitForAll(List<CompletableFuture<DeliveryResult>> futures) {
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .whenComplete((v, e) -> {
                    if (e != null) {
                        logger.warn("Some delivery tasks completed exceptionally", e);
                    }
                })
                .join();
    }

    public DeliveryStatistics getStatistics(DeliveryTarget target) {
        return statistics.get(target);
    }

    public Map<DeliveryTarget, DeliveryStatistics> getAllStatistics() {
        return new ConcurrentHashMap<>(statistics);
    }

    public void logAllStatistics() {
        logger.info("=== Delivery Statistics Summary ===");
        for (Map.Entry<DeliveryTarget, DeliveryStatistics> entry : statistics.entrySet()) {
            logger.info(entry.getValue().getSummary());
        }
        logger.info("=== End Delivery Statistics ===");
    }

    @Override
    public synchronized void close() {
        if (!initialized) {
            return;
        }

        logAllStatistics();

        logger.info("Shutting down MultiTargetDispatcher...");

        for (Map.Entry<DeliveryTarget, ExecutorService> entry : executorServices.entrySet()) {
            DeliveryTarget target = entry.getKey();
            ExecutorService executor = entry.getValue();

            logger.info("Shutting down executor for target: {}", target);
            executor.shutdown();

            try {
                if (!executor.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    logger.warn("Executor for target {} did not terminate gracefully, forcing shutdown", target);
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.warn("Interrupted while waiting for executor shutdown for target: {}", target);
                executor.shutdownNow();
            }
        }

        for (TargetDispatcher dispatcher : dispatchers) {
            try {
                dispatcher.close();
                logger.info("Closed dispatcher for target: {}", dispatcher.getTarget());
            } catch (Exception e) {
                logger.warn("Error closing dispatcher for target: {}", dispatcher.getTarget(), e);
            }
        }

        initialized = false;
        logger.info("MultiTargetDispatcher shutdown complete");
    }
}
