/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.streammanager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class LocalCacheDispatcher implements TargetDispatcher {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(LocalCacheDispatcher.class);
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMdd");
    private static final DateTimeFormatter TIMESTAMP_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private final String cacheDirectory;
    private final int maxFileSizeMB;
    private transient Path currentFilePath;
    private transient long currentFileSize;

    public LocalCacheDispatcher(String cacheDirectory, int maxFileSizeMB) {
        this.cacheDirectory = cacheDirectory;
        this.maxFileSizeMB = maxFileSizeMB;
    }

    public LocalCacheDispatcher(String cacheDirectory) {
        this(cacheDirectory, 100);
    }

    @Override
    public DeliveryTarget getTarget() {
        return DeliveryTarget.LOCAL_CACHE;
    }

    @Override
    public void initialize() throws Exception {
        Path cachePath = Paths.get(cacheDirectory);
        if (!Files.exists(cachePath)) {
            Files.createDirectories(cachePath);
            logger.info("Created local cache directory: {}", cachePath.toAbsolutePath());
        }
        rotateFile();
    }

    private void rotateFile() throws IOException {
        String dateStr = LocalDateTime.now().format(DATE_FORMATTER);
        String fileName = String.format("stream_cache_%s_%d.log", dateStr, System.currentTimeMillis());
        currentFilePath = Paths.get(cacheDirectory, fileName);
        Files.createFile(currentFilePath);
        currentFileSize = 0;
        logger.info("Created new local cache file: {}", currentFilePath.toAbsolutePath());
    }

    private void checkAndRotateFile(int messageSize) throws IOException {
        long maxFileSizeBytes = (long) maxFileSizeMB * 1024 * 1024;
        if (currentFileSize + messageSize > maxFileSizeBytes) {
            rotateFile();
        }
    }

    @Override
    public DeliveryResult deliver(String message, RetryPolicy retryPolicy) {
        long startTime = System.currentTimeMillis();
        int attempt = 0;

        while (true) {
            try {
                String timestamp = LocalDateTime.now().format(TIMESTAMP_FORMATTER);
                String line = String.format("[%s] %s%n", timestamp, message);
                byte[] lineBytes = line.getBytes();

                checkAndRotateFile(lineBytes.length);

                Files.write(currentFilePath, lineBytes, StandardOpenOption.APPEND);
                currentFileSize += lineBytes.length;

                long latency = System.currentTimeMillis() - startTime;
                logger.debug("Successfully cached message to {} on attempt {}",
                        currentFilePath.getFileName(), attempt);
                return DeliveryResult.success(DeliveryTarget.LOCAL_CACHE, attempt, latency);
            } catch (Exception e) {
                logger.warn("Attempt {} to cache message locally failed: {}", attempt, e.getMessage());

                if (!retryPolicy.shouldRetry(attempt)) {
                    long latency = System.currentTimeMillis() - startTime;
                    logger.error("Failed to cache locally after {} attempts: {}",
                            attempt + 1, e.getMessage());
                    return DeliveryResult.failure(DeliveryTarget.LOCAL_CACHE, attempt, latency, e.getMessage());
                }

                try {
                    long backoff = retryPolicy.getBackoffMs(attempt + 1);
                    logger.debug("Retrying local cache in {}ms (attempt {}/{})",
                            backoff, attempt + 1, retryPolicy.getMaxRetries());
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    long latency = System.currentTimeMillis() - startTime;
                    return DeliveryResult.failure(DeliveryTarget.LOCAL_CACHE, attempt, latency,
                            "Interrupted during retry: " + ie.getMessage());
                }
                attempt++;
            }
        }
    }
}
