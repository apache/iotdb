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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.storageengine.load.util;

import java.util.Locale;
import java.util.concurrent.TimeUnit;

/**
 * Progress bucketing and throttling shared by the stages of a LOAD: the analysis stage, the loading
 * stage and the split/dispatch stage all report the same way.
 *
 * <p>A stage divides its work into {@link #DEFAULT_BUCKETS} equal buckets. The caller logs every
 * per-item detail it wants, but only calls the log of the stage itself when {@link
 * #shouldLogProgress} says so: the first item always logs, then every bucket boundary, and at least
 * once per {@link #DEFAULT_LOG_INTERVAL_NANOS} while the stage keeps making slow progress. A large
 * file therefore does not flood the log, while a stage that looks stuck still reports.
 */
public final class LoadProgressLog {

  /** The number of progress buckets, so that at most one stage log is emitted per ten percent. */
  public static final int DEFAULT_BUCKETS = 10;

  /** How long a stage may make progress inside one bucket before it reports again. */
  public static final long DEFAULT_LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(10L);

  private LoadProgressLog() {}

  /**
   * The bucket the finished work belongs to, in {@code [0, DEFAULT_BUCKETS]}.
   *
   * <p>Nothing done is bucket 0 and everything done is the last bucket, so a caller that starts
   * with {@code -1} logs its first item and the item that completes the stage.
   */
  public static int progressBucket(final long total, final long done) {
    return progressBucket(total, done, DEFAULT_BUCKETS);
  }

  public static int progressBucket(final long total, final long done, final int buckets) {
    if (total <= 0L || done <= 0L || buckets <= 0) {
      return 0;
    }
    if (done >= total) {
      return buckets;
    }
    // done < total, so the product stays small for any file length a filesystem can represent.
    return (int) Math.min(buckets, done * (long) buckets / total);
  }

  /**
   * Whether the stage should log now: its first entry, a new bucket, or a long stay in one bucket.
   *
   * @param lastLoggedBucket the bucket of the previous log, or -1 when the stage has not logged yet
   * @param lastLogNanos when the previous log was emitted, in {@link System#nanoTime()} terms
   * @param nowNanos the current {@link System#nanoTime()}
   */
  public static boolean shouldLogProgress(
      final long total,
      final long done,
      final int lastLoggedBucket,
      final long lastLogNanos,
      final long nowNanos) {
    return shouldLogProgress(
        total, done, lastLoggedBucket, lastLogNanos, nowNanos, DEFAULT_LOG_INTERVAL_NANOS);
  }

  public static boolean shouldLogProgress(
      final long total,
      final long done,
      final int lastLoggedBucket,
      final long lastLogNanos,
      final long nowNanos,
      final long logIntervalNanos) {
    return lastLoggedBucket < 0
        || progressBucket(total, done) > lastLoggedBucket
        || nowNanos - lastLogNanos >= logIntervalNanos;
  }

  /**
   * Whether a long stage should emit a liveness line now, at most once per {@link
   * #DEFAULT_LOG_INTERVAL_NANOS}. Unlike {@link #shouldLogProgress}, the first call does not log: a
   * heartbeat reports a stage that has been running for a while, not the start of the stage.
   *
   * @param lastLogNanos when the previous heartbeat was emitted, in {@link System#nanoTime()} terms
   * @param nowNanos the current {@link System#nanoTime()}
   */
  public static boolean shouldLogHeartbeat(final long lastLogNanos, final long nowNanos) {
    return shouldLogHeartbeat(lastLogNanos, nowNanos, DEFAULT_LOG_INTERVAL_NANOS);
  }

  public static boolean shouldLogHeartbeat(
      final long lastLogNanos, final long nowNanos, final long logIntervalNanos) {
    return nowNanos - lastLogNanos >= logIntervalNanos;
  }

  /**
   * The percentage of the work that is done, with a fixed number of decimals for log comparison.
   */
  public static String formatPercent(final long total, final long done) {
    if (total <= 0L) {
      return "100.00";
    }
    return String.format(Locale.ROOT, "%.2f", done * 100.0D / total);
  }

  /** The average throughput of the stage in MB/s, or {@code 0.00} before any work has finished. */
  public static String formatMegaBytesPerSecond(final long doneBytes, final long elapsedNanos) {
    if (doneBytes <= 0L || elapsedNanos <= 0L) {
      return "0.00";
    }
    final double bytesPerSecond = doneBytes * 1_000_000_000.0D / elapsedNanos;
    return String.format(Locale.ROOT, "%.2f", bytesPerSecond / (1024.0D * 1024.0D));
  }

  /** The estimated seconds left for the stage, or 0 when it is finished or cannot be estimated. */
  public static long estimateRemainingSeconds(
      final long totalBytes, final long doneBytes, final long elapsedNanos) {
    if (doneBytes <= 0L || elapsedNanos <= 0L || doneBytes >= totalBytes) {
      return 0L;
    }
    final double bytesPerSecond = doneBytes * 1_000_000_000.0D / elapsedNanos;
    return (long) Math.ceil((totalBytes - doneBytes) / bytesPerSecond);
  }
}
