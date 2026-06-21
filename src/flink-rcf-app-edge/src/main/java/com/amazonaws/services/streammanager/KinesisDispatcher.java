/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.streammanager;

import com.amazonaws.ClientConfiguration;
import com.amazonaws.regions.Regions;
import com.amazonaws.services.kinesis.AmazonKinesis;
import com.amazonaws.services.kinesis.AmazonKinesisClientBuilder;
import com.amazonaws.services.kinesis.model.PutRecordRequest;
import com.amazonaws.services.kinesis.model.PutRecordResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.UUID;

public class KinesisDispatcher implements TargetDispatcher {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(KinesisDispatcher.class);

    private final String region;
    private final String streamName;
    private transient AmazonKinesis kinesisClient;

    public KinesisDispatcher(String region, String streamName) {
        this.region = region;
        this.streamName = streamName;
    }

    @Override
    public DeliveryTarget getTarget() {
        return DeliveryTarget.KINESIS;
    }

    @Override
    public void initialize() throws Exception {
        final ClientConfiguration clientConfiguration = new ClientConfiguration()
                .withMaxConnections(5000)
                .withRequestTimeout(20 * 1000)
                .withMaxErrorRetry(0);

        this.kinesisClient = AmazonKinesisClientBuilder.standard()
                .withRegion(Regions.fromName(region))
                .withClientConfiguration(clientConfiguration)
                .build();

        logger.info("Initialized Kinesis client for stream: {} in region: {}", streamName, region);
    }

    @Override
    public DeliveryResult deliver(String message, RetryPolicy retryPolicy) {
        long startTime = System.currentTimeMillis();
        int attempt = 0;

        while (true) {
            try {
                PutRecordRequest request = new PutRecordRequest()
                        .withStreamName(streamName)
                        .withData(ByteBuffer.wrap(message.getBytes()))
                        .withPartitionKey(UUID.randomUUID().toString());

                PutRecordResult result = kinesisClient.putRecord(request);
                long latency = System.currentTimeMillis() - startTime;
                logger.debug("Successfully put record to Kinesis stream {} on attempt {}, shardId: {}, sequenceNumber: {}",
                        streamName, attempt, result.getShardId(), result.getSequenceNumber());
                return DeliveryResult.success(DeliveryTarget.KINESIS, attempt, latency);
            } catch (Exception e) {
                logger.warn("Attempt {} to put record to Kinesis failed: {}", attempt, e.getMessage());

                if (!retryPolicy.shouldRetry(attempt)) {
                    long latency = System.currentTimeMillis() - startTime;
                    logger.error("Failed to put record to Kinesis after {} attempts: {}",
                            attempt + 1, e.getMessage());
                    return DeliveryResult.failure(DeliveryTarget.KINESIS, attempt, latency, e.getMessage());
                }

                try {
                    long backoff = retryPolicy.getBackoffMs(attempt + 1);
                    logger.debug("Retrying Kinesis put in {}ms (attempt {}/{})",
                            backoff, attempt + 1, retryPolicy.getMaxRetries());
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    long latency = System.currentTimeMillis() - startTime;
                    return DeliveryResult.failure(DeliveryTarget.KINESIS, attempt, latency,
                            "Interrupted during retry: " + ie.getMessage());
                }
                attempt++;
            }
        }
    }

    @Override
    public void close() {
        if (kinesisClient != null) {
            try {
                kinesisClient.shutdown();
            } catch (Exception e) {
                logger.warn("Error closing Kinesis client: {}", e.getMessage());
            }
        }
    }
}
