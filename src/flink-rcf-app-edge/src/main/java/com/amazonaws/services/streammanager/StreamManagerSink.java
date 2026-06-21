/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.streammanager;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * Sink function for AWS IoT Greengrass v2 StreamManager with multi-target dispatching support.
 * Supports dispatching to Greengrass StreamManager, local cache, and direct Kinesis delivery
 * with failure isolation, per-target retry, and delivery statistics.
 */
public class StreamManagerSink extends RichSinkFunction<String> implements CheckpointedFunction {
	private static final long serialVersionUID = -2385268979569454729L;
	private static final long RECORDS_FLUSH_INTERVAL_MILLISECONDS = 60L * 1000L;
	private final Logger logger = LoggerFactory.getLogger(getClass());

	private final String region;
	private final String targetGGStream;
	private final String streamMgrHost;
	private final String streamMgrPort;
	private final String kinesisExportStreamName;
	private final Integer batchSize;
	private final String localCacheDirectory;
	private final boolean enableLocalCache;
	private final boolean enableDirectKinesis;

	private final BlockingQueue<String> bufferedRecords;
	private transient ListState<String> checkPointedState;
	private transient MultiTargetDispatcher multiTargetDispatcher;
	private long emptyListTimestamp;

	public StreamManagerSink(String region, String targetGGStream, String streamMgrHost,
							 String streamMgrPort, String kinesisExportStreamName, int batchSize) {
		this(region, targetGGStream, streamMgrHost, streamMgrPort, kinesisExportStreamName,
				batchSize, null, false, false);
	}

	public StreamManagerSink(String region, String targetGGStream, String streamMgrHost,
							 String streamMgrPort, String kinesisExportStreamName, int batchSize,
							 String localCacheDirectory, boolean enableLocalCache, boolean enableDirectKinesis) {
		this.region = region;
		this.targetGGStream = targetGGStream;
		this.streamMgrHost = streamMgrHost;
		this.streamMgrPort = streamMgrPort;
		this.kinesisExportStreamName = kinesisExportStreamName;
		this.batchSize = batchSize;
		this.localCacheDirectory = localCacheDirectory;
		this.enableLocalCache = enableLocalCache;
		this.enableDirectKinesis = enableDirectKinesis;
		this.bufferedRecords = new LinkedBlockingQueue<>();
		this.emptyListTimestamp = System.currentTimeMillis();
	}

	@Override
	public void open(Configuration parameters) throws Exception {
		super.open(parameters);
		this.multiTargetDispatcher = createMultiTargetDispatcher();
		this.multiTargetDispatcher.initialize();
		logger.info("StreamManagerSink opened with multi-target dispatching enabled");
	}

	private MultiTargetDispatcher createMultiTargetDispatcher() {
		List<TargetDispatcher> dispatchers = new ArrayList<>();

		dispatchers.add(new GreengrassDispatcher(region, targetGGStream, streamMgrHost,
				streamMgrPort, kinesisExportStreamName));

		if (enableLocalCache && localCacheDirectory != null) {
			dispatchers.add(new LocalCacheDispatcher(localCacheDirectory));
		}

		if (enableDirectKinesis && kinesisExportStreamName != null) {
			dispatchers.add(new KinesisDispatcher(region, kinesisExportStreamName));
		}

		DispatchRule dispatchRule = DispatchRule.allTargets();

		Map<DeliveryTarget, RetryPolicy> retryPolicies = Map.of(
				DeliveryTarget.GREENGRASS, new RetryPolicy(3, 100, 2.0, 5000),
				DeliveryTarget.LOCAL_CACHE, new RetryPolicy(2, 50, 1.5, 1000),
				DeliveryTarget.KINESIS, new RetryPolicy(3, 200, 2.0, 10000)
		);

		return new MultiTargetDispatcher(dispatchers, dispatchRule, retryPolicies);
	}

	@Override
	public void invoke(String points, @SuppressWarnings("rawtypes") Context context) {
		bufferedRecords.add(points);

		if (shouldPublish()) {
			flushBufferedRecords();
		}
	}

	private void flushBufferedRecords() {
		while (!bufferedRecords.isEmpty()) {
			List<String> recordsToSend = new ArrayList<>(batchSize);
			bufferedRecords.drainTo(recordsToSend, batchSize);
			writeBatch(recordsToSend);
		}
		emptyListTimestamp = System.currentTimeMillis();
	}

	private void writeBatch(List<String> recordsToSend) {
		String stringRecs = String.join(", ", recordsToSend);
		logger.info("Dispatching batch of {} records to {} targets",
				recordsToSend.size(), multiTargetDispatcher.getAllStatistics().size());

		List<CompletableFuture<DeliveryResult>> futures = multiTargetDispatcher.dispatch(stringRecs);

		for (CompletableFuture<DeliveryResult> future : futures) {
			future.whenComplete((result, ex) -> {
				if (result != null) {
					if (result.isSuccess()) {
						logger.debug("Successfully delivered to {} after {} attempts in {}ms",
								result.getTarget(), result.getRetryCount() + 1, result.getLatencyMs());
					} else {
						logger.warn("Failed to deliver to {} after {} attempts in {}ms: {}",
								result.getTarget(), result.getRetryCount() + 1, result.getLatencyMs(),
								result.getErrorMessage());
					}
				}
				if (ex != null) {
					logger.error("Delivery future completed exceptionally", ex);
				}
			});
		}
	}

	private boolean shouldPublish() {
		if (bufferedRecords.size() >= batchSize) {
			logger.debug("Batch of size {} should get published", bufferedRecords.size());
			return true;
		} else if (System.currentTimeMillis() - emptyListTimestamp >= RECORDS_FLUSH_INTERVAL_MILLISECONDS) {
			logger.debug("Records after flush interval should get published");
			return true;
		}
		return false;
	}

	@Override
	public void close() throws Exception {
		logger.info("Closing StreamManagerSink, flushing remaining records...");
		flushBufferedRecords();

		if (multiTargetDispatcher != null) {
			multiTargetDispatcher.logAllStatistics();
			multiTargetDispatcher.close();
		}

		super.close();
		logger.info("StreamManagerSink closed");
	}

	@Override
	public void snapshotState(FunctionSnapshotContext functionSnapshotContext) throws Exception {
		checkPointedState.clear();
		for (String bufferedRecord : bufferedRecords) {
			checkPointedState.add(bufferedRecord);
		}
		logger.debug("Snapshot state with {} buffered records", bufferedRecords.size());
	}

	@Override
	public void initializeState(FunctionInitializationContext functionInitializationContext) throws Exception {
		ListStateDescriptor<String> descriptor = new ListStateDescriptor<>("recordList", String.class);
		checkPointedState = functionInitializationContext.getOperatorStateStore().getListState(descriptor);

		if (functionInitializationContext.isRestored()) {
			int restoredCount = 0;
			for (String element : checkPointedState.get()) {
				bufferedRecords.add(element);
				restoredCount++;
			}
			logger.info("Restored {} records from checkpoint", restoredCount);
		}
	}

	public MultiTargetDispatcher getMultiTargetDispatcher() {
		return multiTargetDispatcher;
	}
}