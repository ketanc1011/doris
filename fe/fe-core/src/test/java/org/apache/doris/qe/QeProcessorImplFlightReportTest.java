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

package org.apache.doris.qe;

import org.apache.doris.arrowflight.FlightSqlQueryCancellation;
import org.apache.doris.common.Status;
import org.apache.doris.proto.InternalService.PCancelPlanFragmentResult;
import org.apache.doris.proto.Types;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TReportExecStatusParams;
import org.apache.doris.thrift.TReportExecStatusResult;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.util.concurrent.Futures;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;

/** A failure a BE reports for an Arrow Flight query whose coordinator the FE released cancels its route. */
class QeProcessorImplFlightReportTest {
    private static final TNetworkAddress BE1 = new TNetworkAddress("be1", 8060);
    private static final TNetworkAddress BE2 = new TNetworkAddress("be2", 8060);

    private BackendServiceProxy proxy;
    private MockedStatic<BackendServiceProxy> singleton;
    private TUniqueId registeredQueryId;
    private TUniqueId routedQueryId;

    @BeforeEach
    void setUp() throws Exception {
        proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Futures.immediateFuture(PCancelPlanFragmentResult.newBuilder()
                        .setStatus(Types.PStatus.newBuilder().setStatusCode(0)).build()));
        singleton = Mockito.mockStatic(BackendServiceProxy.class);
        singleton.when(BackendServiceProxy::getInstance).thenReturn(proxy);
    }

    @AfterEach
    void cleanup() {
        if (registeredQueryId != null) {
            QeProcessorImpl.INSTANCE.unregisterQuery(registeredQueryId);
        }
        if (routedQueryId != null) {
            // Drop a route a test left behind in the process-wide registry.
            FlightSqlQueryCancellation.INSTANCE.cancelFailedQuery(routedQueryId,
                    new Status(TStatusCode.INTERNAL_ERROR, "test cleanup"));
        }
        singleton.close();
    }

    @Test
    void failureOfReleasedFlightQueryCancelsItOnEveryBackend() throws Exception {
        TUniqueId queryId = routed(new TUniqueId(54321, 1));

        TReportExecStatusResult result = report(failed(queryId, TStatusCode.INVALID_ARGUMENT, "boom 12345"));

        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode());
        ArgumentCaptor<Status> reasons = ArgumentCaptor.forClass(Status.class);
        Mockito.verify(proxy, Mockito.times(2))
                .cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.eq(queryId), reasons.capture());
        for (Status reason : reasons.getAllValues()) {
            Assertions.assertEquals(TStatusCode.INVALID_ARGUMENT, reason.getErrorCode());
            Assertions.assertTrue(reason.getErrorMsg().contains("boom 12345"));
        }
        // The route is taken: a second report of the same failure starts no second round.
        report(failed(queryId, TStatusCode.INVALID_ARGUMENT, "boom 12345"));
        Mockito.verify(proxy, Mockito.times(2))
                .cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    void statusesThatAreNotFailuresDoNotCancel() throws Exception {
        TUniqueId queryId = routed(new TUniqueId(54321, 2));

        report(failed(queryId, TStatusCode.OK, null));
        report(failed(queryId, TStatusCode.LIMIT_REACH, "limit reach"));
        report(failed(queryId, TStatusCode.CANCELLED, "already cancelled"));

        Mockito.verifyNoInteractions(proxy);
    }

    @Test
    void liveCoordinatorHandlesTheReportNotTheRoute() throws Exception {
        TUniqueId queryId = routed(new TUniqueId(54321, 3));
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getQueryOptions()).thenReturn(new TQueryOptions());
        QeProcessorImpl.INSTANCE.registerQuery(queryId, new QeProcessorImpl.QueryInfo(coordinator));
        registeredQueryId = queryId;
        TReportExecStatusParams params = failed(queryId, TStatusCode.INVALID_ARGUMENT, "boom 12345");

        report(params);

        Mockito.verify(coordinator, Mockito.times(1)).updateFragmentExecStatus(params);
        Mockito.verifyNoInteractions(proxy);
    }

    @Test
    void failureOfQueryWithoutRouteIsIgnored() {
        TReportExecStatusResult result = report(
                failed(new TUniqueId(54321, 4), TStatusCode.INVALID_ARGUMENT, "boom"));

        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode());
        Mockito.verifyNoInteractions(proxy);
    }

    // Registers a Flight route for the query, as StmtExecutor does after dispatch, with no coordinator.
    private TUniqueId routed(TUniqueId queryId) {
        FlightSqlQueryCancellation.INSTANCE.register(queryId, Collections.singletonList(queryId),
                Arrays.asList(BE1, BE2), 60);
        routedQueryId = queryId;
        return queryId;
    }

    private static TReportExecStatusParams failed(TUniqueId queryId, TStatusCode code, String message) {
        TStatus status = new TStatus(code);
        if (message != null) {
            status.addToErrorMsgs(message);
        }
        return new TReportExecStatusParams()
                .setQueryId(queryId)
                .setFragmentId(2)
                .setBackendId(9)
                .setDone(true)
                .setStatus(status);
    }

    private static TReportExecStatusResult report(TReportExecStatusParams params) {
        return QeProcessorImpl.INSTANCE.reportExecStatus(params, new TNetworkAddress("127.0.0.1", 9050));
    }
}
