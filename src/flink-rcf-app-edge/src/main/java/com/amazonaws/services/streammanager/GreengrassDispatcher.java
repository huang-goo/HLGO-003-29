/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.streammanager;

import com.amazonaws.greengrass.streammanager.client.StreamManagerClient;
import com.amazonaws.greengrass.streammanager.client.StreamManagerClientFactory;
import com.amazonaws.greengrass.streammanager.client.config.StreamManagerClientConfig;
import com.amazonaws.greengrass.streammanager.client.config.StreamManagerServerInfo;
import com.amazonaws.greengrass.streammanager.client.exception.StreamManagerException;
import com.amazonaws.greengrass.streammanager.model.MessageStreamDefinition;
import com.amazonaws.greengrass.streammanager.model.Persistence;
import com.amazonaws.greengrass.streammanager.model.StrategyOnFull;
import com.amazonaws.greengrass.streammanager.model.export.ExportDefinition;
import com.amazonaws.greengrass.streammanager.model.export.KinesisConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;

public class GreengrassDispatcher implements TargetDispatcher {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(GreengrassDispatcher.class);

    private final String region;
    private final String targetGGStream;
    private final String streamMgrHost;
    private final String streamMgrPort;
    private final String kinesisExportStreamName;

    private transient StreamManagerClient writeClient;

    public GreengrassDispatcher(String region, String targetGGStream, String streamMgrHost,
                                String streamMgrPort, String kinesisExportStreamName) {
        this.region = region;
        this.targetGGStream = targetGGStream;
        this.streamMgrHost = streamMgrHost;
        this.streamMgrPort = streamMgrPort;
        this.kinesisExportStreamName = kinesisExportStreamName;
    }

    @Override
    public DeliveryTarget getTarget() {
        return DeliveryTarget.GREENGRASS;
    }

    @Override
    public void initialize() throws Exception {
        final StreamManagerClientConfig clientConfig = StreamManagerClientConfig.builder()
                .logger(logger)
                .serverInfo(StreamManagerServerInfo.builder()
                        .host(streamMgrHost)
                        .port(Integer.parseInt(streamMgrPort)).build())
                .build();
        this.writeClient = StreamManagerClientFactory.standard().withClientConfig(clientConfig).build();

        try {
            this.writeClient.createMessageStream(new MessageStreamDefinition().withName(targetGGStream)
                    .withMaxSize(268435456L)
                    .withStreamSegmentSize(16777216L)
                    .withTimeToLiveMillis(null)
                    .withStrategyOnFull(StrategyOnFull.OverwriteOldestData)
                    .withPersistence(Persistence.File)
                    .withFlushOnWrite(false)
                    .withExportDefinition(
                            new ExportDefinition()
                                    .withKinesis(new ArrayList<KinesisConfig>() {
                                        {
                                            add(new KinesisConfig()
                                                    .withIdentifier("KinesisExport" + kinesisExportStreamName)
                                                    .withBatchSize(1L)
                                                    .withKinesisStreamName(kinesisExportStreamName));
                                        }
                                    })
                                    .withIotAnalytics(null)
                                    .withIotSitewise(null)
                                    .withHttp(null)
                                    .withS3TaskExecutor(null)
                    )
            );
        } catch (StreamManagerException e) {
            logger.warn("Failed to create Greengrass stream: {}", e.getMessage());
        }
    }

    @Override
    public DeliveryResult deliver(String message, RetryPolicy retryPolicy) {
        long startTime = System.currentTimeMillis();
        int attempt = 0;

        while (true) {
            try {
                this.writeClient.appendMessage(targetGGStream, message.getBytes());
                long latency = System.currentTimeMillis() - startTime;
                logger.debug("Successfully delivered message to Greengrass stream {} on attempt {}",
                        targetGGStream, attempt);
                return DeliveryResult.success(DeliveryTarget.GREENGRASS, attempt, latency);
            } catch (Exception e) {
                logger.warn("Attempt {} to deliver to Greengrass failed: {}", attempt, e.getMessage());

                if (!retryPolicy.shouldRetry(attempt)) {
                    long latency = System.currentTimeMillis() - startTime;
                    logger.error("Failed to deliver to Greengrass after {} attempts: {}",
                            attempt + 1, e.getMessage());
                    return DeliveryResult.failure(DeliveryTarget.GREENGRASS, attempt, latency, e.getMessage());
                }

                try {
                    long backoff = retryPolicy.getBackoffMs(attempt + 1);
                    logger.debug("Retrying Greengrass delivery in {}ms (attempt {}/{})",
                            backoff, attempt + 1, retryPolicy.getMaxRetries());
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    long latency = System.currentTimeMillis() - startTime;
                    return DeliveryResult.failure(DeliveryTarget.GREENGRASS, attempt, latency,
                            "Interrupted during retry: " + ie.getMessage());
                }
                attempt++;
            }
        }
    }

    @Override
    public void close() {
        if (writeClient != null) {
            try {
                writeClient.close();
            } catch (Exception e) {
                logger.warn("Error closing Greengrass client: {}", e.getMessage());
            }
        }
    }
}
