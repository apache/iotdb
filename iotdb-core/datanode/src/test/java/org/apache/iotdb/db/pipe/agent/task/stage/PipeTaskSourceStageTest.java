/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.pipe.agent.task.stage;

import org.apache.iotdb.commons.pipe.agent.task.connection.EventSupplier;
import org.apache.iotdb.pipe.api.PipeExtractor;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeExtractorRuntimeConfiguration;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class PipeTaskSourceStageTest {

  @Test
  public void testSupplierWaitsForSourceStartAndNotifiesProcessor() throws Exception {
    final TestExtractor extractor = new TestExtractor(null);
    final PipeTaskSourceStage stage = new PipeTaskSourceStage(extractor);
    final AtomicInteger notifications = new AtomicInteger();
    stage.setSourceStartedCallback(notifications::incrementAndGet);
    final EventSupplier supplier = stage.getEventSupplier();

    Assert.assertNull(supplier.supply());
    Assert.assertEquals(0, extractor.supplyCount);

    stage.create();
    stage.start();

    Assert.assertNull(supplier.supply());
    Assert.assertEquals(1, extractor.supplyCount);
    Assert.assertEquals(1, notifications.get());
  }

  @Test
  public void testFailedSourceStartClosesPartiallyStartedExtractorOnce() {
    final TestExtractor extractor = new TestExtractor(new IllegalStateException("failed"));
    final PipeTaskSourceStage stage = new PipeTaskSourceStage(extractor);
    stage.create();

    final PipeException startFailure = Assert.assertThrows(PipeException.class, stage::start);
    Assert.assertEquals(1, extractor.closeCount);
    Assert.assertSame(startFailure, Assert.assertThrows(PipeException.class, stage::start));

    stage.drop();
    Assert.assertEquals(1, extractor.closeCount);
  }

  @Test
  public void testSupplierRemainsGatedUntilAsynchronousSourceStartCompletes() throws Exception {
    final CountDownLatch startEntered = new CountDownLatch(1);
    final CountDownLatch allowStartToComplete = new CountDownLatch(1);
    final TestExtractor extractor = new TestExtractor(startEntered, allowStartToComplete);
    final PipeTaskSourceStage stage = new PipeTaskSourceStage(extractor);
    final EventSupplier supplier = stage.getEventSupplier();
    stage.create();

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<?> startFuture = executor.submit(stage::start);
      Assert.assertTrue(startEntered.await(1, TimeUnit.SECONDS));
      Assert.assertNull(supplier.supply());
      Assert.assertEquals(0, extractor.supplyCount);

      allowStartToComplete.countDown();
      startFuture.get(1, TimeUnit.SECONDS);
      Assert.assertNull(supplier.supply());
      Assert.assertEquals(1, extractor.supplyCount);
    } finally {
      allowStartToComplete.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testSupplierGateIsResetAcrossStopAndRestart() throws Exception {
    final TestExtractor extractor = new TestExtractor(null);
    final PipeTaskSourceStage stage = new PipeTaskSourceStage(extractor);
    final EventSupplier supplier = stage.getEventSupplier();
    final AtomicInteger notifications = new AtomicInteger();
    stage.setSourceStartedCallback(notifications::incrementAndGet);
    stage.create();

    stage.start();
    Assert.assertNull(supplier.supply());
    Assert.assertEquals(1, extractor.supplyCount);

    stage.stop();
    Assert.assertNull(supplier.supply());
    Assert.assertEquals(1, extractor.supplyCount);

    stage.start();
    Assert.assertEquals(2, notifications.get());
    Assert.assertNull(supplier.supply());
    Assert.assertEquals(2, extractor.supplyCount);
  }

  @Test
  public void testSourceStartErrorRemainsPrimaryAndDropRetriesFailedClose() throws Exception {
    final AssertionError startError = new AssertionError("start failed");
    final AssertionError closeError = new AssertionError("close failed");
    final TestExtractor extractor = new TestExtractor(startError, closeError);
    final PipeTaskSourceStage stage = new PipeTaskSourceStage(extractor);
    stage.create();

    final AssertionError thrown = Assert.assertThrows(AssertionError.class, stage::start);
    Assert.assertSame(startError, thrown);
    Assert.assertArrayEquals(new Throwable[] {closeError}, thrown.getSuppressed());
    Assert.assertNull(stage.getEventSupplier().supply());

    stage.drop();
    Assert.assertEquals(2, extractor.closeCount);
  }

  @Test
  public void testSourceStartedCallbackFailureClosesExtractorAndKeepsSupplierGated()
      throws Exception {
    final TestExtractor extractor = new TestExtractor(null);
    final PipeTaskSourceStage stage = new PipeTaskSourceStage(extractor);
    final EventSupplier supplier = stage.getEventSupplier();
    final IllegalStateException callbackFailure = new IllegalStateException("callback failed");
    stage.setSourceStartedCallback(
        () -> {
          throw callbackFailure;
        });
    stage.create();

    final PipeException thrown = Assert.assertThrows(PipeException.class, stage::start);
    Assert.assertSame(callbackFailure, thrown.getCause());
    Assert.assertNull(supplier.supply());
    Assert.assertEquals(0, extractor.supplyCount);
    Assert.assertEquals(1, extractor.closeCount);

    stage.drop();
    Assert.assertEquals(1, extractor.closeCount);
  }

  private static class TestExtractor implements PipeExtractor {

    private final RuntimeException startException;
    private final Error startError;
    private final Error closeError;
    private final CountDownLatch startEntered;
    private final CountDownLatch allowStartToComplete;
    private boolean started;
    private int supplyCount;
    private int closeCount;

    private TestExtractor(final RuntimeException startException) {
      this.startException = startException;
      startError = null;
      closeError = null;
      startEntered = null;
      allowStartToComplete = null;
    }

    private TestExtractor(
        final CountDownLatch startEntered, final CountDownLatch allowStartToComplete) {
      startException = null;
      startError = null;
      closeError = null;
      this.startEntered = startEntered;
      this.allowStartToComplete = allowStartToComplete;
    }

    private TestExtractor(final Error startError, final Error closeError) {
      startException = null;
      this.startError = startError;
      this.closeError = closeError;
      startEntered = null;
      allowStartToComplete = null;
    }

    @Override
    public void validate(final PipeParameterValidator validator) {}

    @Override
    public void customize(
        final PipeParameters parameters, final PipeExtractorRuntimeConfiguration configuration) {}

    @Override
    public void start() throws Exception {
      if (startEntered != null) {
        startEntered.countDown();
        allowStartToComplete.await();
      }
      started = true;
      if (startException != null) {
        throw startException;
      }
      if (startError != null) {
        throw startError;
      }
    }

    @Override
    public Event supply() {
      Assert.assertTrue(started);
      supplyCount++;
      return null;
    }

    @Override
    public void close() {
      closeCount++;
      if (closeError != null && closeCount == 1) {
        throw closeError;
      }
    }
  }
}
