/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.streammanager;

import java.io.Serializable;
import java.util.Set;

public interface DispatchRule extends Serializable {
    Set<DeliveryTarget> getTargets(String message);

    static DispatchRule allTargets() {
        return message -> Set.of(DeliveryTarget.values());
    }

    static DispatchRule targetsOnly(DeliveryTarget... targets) {
        return message -> Set.of(targets);
    }
}
