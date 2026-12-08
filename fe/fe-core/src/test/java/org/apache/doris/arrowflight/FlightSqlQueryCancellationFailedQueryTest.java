// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.arrowflight;

import org.apache.doris.common.Status;
import org.apache.doris.proto.InternalService.PCancelPlanFragmentResult;
import org.apache.doris.proto.Types;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.util.concurrent.Futures;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** A BE's failure report, after the FE released the coordinator, cancels the query on the route's BEs. */
class FlightSqlQueryCancellationFailedQueryTest {
    private static final TNetworkAddress BE1 = new TNetworkAddress("be1", 8060);
    private static final TNetworkAddress BE2 = new TNetworkAddress("be2", 8060);

    private final AtomicLong clock = new AtomicLong();
    private BackendServiceProxy proxy;

    @BeforeEach
    void setUp() throws Exception {
        proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Futures.immediateFuture(PCancelPlanFragmentResult.newBuilder()
                        .setStatus(Types.PStatus.newBuilder().setStatusCode(0)).build()));
    }

    private FlightSqlQueryCancellation registry(int resultCapacity) {
        return new FlightSqlQueryCancellation(clock::get, resultCapacity, 1_000_000);
    }

    private static TUniqueId id(long hi, long lo) {
        return new TUniqueId(hi, lo);
    }

    private static Status failure() {
        return new Status(TStatusCode.INVALID_ARGUMENT, "boom 12345");
    }

    @Test
    void failureReachesEveryBackendWithTheOriginalStatus() throws Exception {
        FlightSqlQueryCancellation registry = registry(100);
        TUniqueId query = id(1, 1);
        // Parallel result sink: the result id is the query id.
        registry.register(query, Collections.singletonList(query), Arrays.asList(BE1, BE2), 60);
        try (MockedStatic<BackendServiceProxy> singleton = Mockito.mockStatic(BackendServiceProxy.class)) {
            singleton.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertTrue(registry.cancelFailedQuery(query, failure()));
        }
        ArgumentCaptor<TNetworkAddress> backends = ArgumentCaptor.forClass(TNetworkAddress.class);
        ArgumentCaptor<Status> reasons = ArgumentCaptor.forClass(Status.class);
        Mockito.verify(proxy, Mockito.times(2))
                .cancelPipelineXPlanFragmentAsync(backends.capture(), Mockito.eq(query), reasons.capture());
        Assertions.assertEquals(Arrays.asList(BE1, BE2), backends.getAllValues());
        for (Status reason : reasons.getAllValues()) {
            Assertions.assertEquals(TStatusCode.INVALID_ARGUMENT, reason.getErrorCode());
            Assertions.assertTrue(reason.getErrorMsg().contains("boom 12345"));
        }
    }

    @Test
    void routeIsFoundByQueryIdWhenResultIdsAreInstanceIds() throws Exception {
        FlightSqlQueryCancellation registry = registry(100);
        TUniqueId query = id(2, 2);
        registry.register(query, Arrays.asList(id(2, 10), id(2, 11)), Arrays.asList(BE1, BE2), 60);
        try (MockedStatic<BackendServiceProxy> singleton = Mockito.mockStatic(BackendServiceProxy.class)) {
            singleton.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertTrue(registry.cancelFailedQuery(query, failure()));
        }
        Mockito.verify(proxy, Mockito.times(2))
                .cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.eq(query), Mockito.any());
        Assertions.assertEquals(0, registry.routedResults());
        Assertions.assertEquals(0, registry.routedQueries());
    }

    @Test
    void secondReportAndUnknownQuerySendNothing() throws Exception {
        FlightSqlQueryCancellation registry = registry(100);
        TUniqueId query = id(3, 3);
        registry.register(query, Collections.singletonList(query), Arrays.asList(BE1, BE2), 60);
        try (MockedStatic<BackendServiceProxy> singleton = Mockito.mockStatic(BackendServiceProxy.class)) {
            singleton.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertTrue(registry.cancelFailedQuery(query, failure()));
            Assertions.assertFalse(registry.cancelFailedQuery(query, failure()));
            Assertions.assertFalse(registry.cancelFailedQuery(id(9, 9), failure()));
            // The early close of a stream the cancellation ended finds no route either.
            Assertions.assertEquals(TStatusCode.NOT_FOUND, registry.cancel(query).getStatusCode());
        }
        Mockito.verify(proxy, Mockito.times(2))
                .cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    void expiredRouteSendsNothingAndIsDropped() throws Exception {
        FlightSqlQueryCancellation registry = registry(100);
        TUniqueId query = id(4, 4);
        registry.register(query, Collections.singletonList(query), Arrays.asList(BE1, BE2), 0);
        clock.addAndGet(TimeUnit.SECONDS.toNanos(6)); // timeout 0 + 5 s
        try (MockedStatic<BackendServiceProxy> singleton = Mockito.mockStatic(BackendServiceProxy.class)) {
            singleton.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertFalse(registry.cancelFailedQuery(query, failure()));
        }
        Mockito.verifyNoInteractions(proxy);
        Assertions.assertEquals(0, registry.routedQueries());
        Assertions.assertEquals(0, registry.routedBackends());
    }

    @Test
    void evictingARouteDropsItsQueryIndexEntry() throws Exception {
        FlightSqlQueryCancellation registry = registry(1);
        TUniqueId first = id(5, 1);
        TUniqueId second = id(5, 2);
        registry.register(first, Collections.singletonList(first), Collections.singletonList(BE1), 60);
        registry.register(second, Collections.singletonList(second), Collections.singletonList(BE2), 60);
        Assertions.assertEquals(1, registry.routedQueries());
        try (MockedStatic<BackendServiceProxy> singleton = Mockito.mockStatic(BackendServiceProxy.class)) {
            singleton.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertFalse(registry.cancelFailedQuery(first, failure()));
            Assertions.assertTrue(registry.cancelFailedQuery(second, failure()));
        }
        Mockito.verify(proxy).cancelPipelineXPlanFragmentAsync(Mockito.eq(BE2), Mockito.eq(second), Mockito.any());
        Assertions.assertEquals(0, registry.routedQueries());
    }

    @Test
    void successfulEarlyCloseAlsoDropsTheQueryIndexEntry() throws Exception {
        FlightSqlQueryCancellation registry = registry(100);
        TUniqueId query = id(6, 6);
        registry.register(query, Collections.singletonList(query), Collections.singletonList(BE1), 60);
        try (MockedStatic<BackendServiceProxy> singleton = Mockito.mockStatic(BackendServiceProxy.class)) {
            singleton.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertEquals(TStatusCode.OK, registry.cancel(query).getStatusCode());
        }
        Assertions.assertEquals(0, registry.routedQueries());
        Assertions.assertEquals(0, registry.routedResults());
    }
}
