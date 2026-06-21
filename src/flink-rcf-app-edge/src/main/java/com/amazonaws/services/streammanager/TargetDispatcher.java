/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.streammanager;

import java.io.Closeable;
import java.io.Serializable;

public interface TargetDispatcher extends Serializable, Closeable {
    DeliveryTarget getTarget();

    void initialize() throws Exception;

    DeliveryResult deliver(String message, RetryPolicy retryPolicy) throws Exception;

    @Override
    default void close() {
    }
}
