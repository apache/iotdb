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
package org.apache.iotdb.db.storageengine.rescon.memory;

import org.apache.iotdb.commons.memory.IMemoryBlock;
import org.apache.iotdb.commons.memory.MemoryBlockType;
import org.apache.iotdb.db.conf.DataNodeMemoryConfig;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.service.metrics.memory.StorageEngineMemoryMetrics;
import org.apache.iotdb.db.utils.TypeServices;
import org.apache.iotdb.db.utils.datastructure.TVListSortAlgorithm;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.write.UnSupportedDataTypeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Array;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;
import java.util.function.ToLongFunction;

/** Manage all primitive data lists in memory, including get and release operations. */
public class PrimitiveArrayManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(PrimitiveArrayManager.class);

  private static final IoTDBConfig CONFIG = IoTDBDescriptor.getInstance().getConfig();

  private static final DataNodeMemoryConfig MEMORY_CONFIG =
      IoTDBDescriptor.getInstance().getMemoryConfig();

  public static final int ARRAY_SIZE = CONFIG.getPrimitiveArraySize();

  public static final TVListSortAlgorithm TVLIST_SORT_ALGORITHM = CONFIG.getTvListSortAlgorithm();

  /**
   * The actual used memory will be 50% larger than the statistic, so we need to limit the size of
   * POOLED_ARRAYS_MEMORY_THRESHOLD, make it smaller than its actual allowed value.
   */
  private static final double AMPLIFICATION_FACTOR = 1.5;

  /** memory block for all arrays */
  private static final IMemoryBlock POOLED_ARRAYS_MEMORY_BLOCK =
      MEMORY_CONFIG
          .getBufferedArraysMemoryManager()
          .exactAllocateReadOnly(
              "BufferedArrays", MemoryBlockType.DYNAMIC, () -> getPooledArrayMemoryInBytes(0));

  /** threshold total size of arrays for all data types */
  private static final double POOLED_ARRAYS_MEMORY_THRESHOLD =
      POOLED_ARRAYS_MEMORY_BLOCK.getTotalMemorySizeInBytes() / AMPLIFICATION_FACTOR;

  /** TSDataType#serialize() -> ArrayDeque<Array>, VECTOR and UNKNOWN are ignored */
  private static final ArrayDeque[] POOLED_ARRAYS = new ArrayDeque[TSDataType.values().length];

  // Indexed by TSDataType#serialize(), like POOLED_ARRAYS. Resolve the array type once at startup.
  private static final ToLongFunction<Object>[] ARRAY_SIZE_CALCULATORS =
      createArraySizeCalculators();

  /**
   * Retained bytes of one pooled array element, per {@link TSDataType#serialize()}. All supported
   * arrays have the same object layout (header plus a fixed element width), so the retained size is
   * computed inline from the length instead of invoking a per-type calculator on every borrow and
   * return.
   */
  private static final int[] ARRAY_ELEMENT_BYTES = createArrayElementBytes();

  private static int[] createArrayElementBytes() {
    int[] bytes = new int[TSDataType.values().length];
    for (TSDataType dataType : TSDataType.values()) {
      switch (dataType) {
        case BOOLEAN -> bytes[dataType.serialize()] = Byte.BYTES;
        case INT32, DATE, FLOAT -> bytes[dataType.serialize()] = Integer.BYTES;
        case INT64, TIMESTAMP, DOUBLE -> bytes[dataType.serialize()] = Long.BYTES;
        case TEXT, STRING, BLOB, OBJECT ->
            bytes[dataType.serialize()] = RamUsageEstimator.NUM_BYTES_OBJECT_REF;
        default -> {
          // VECTOR and UNKNOWN are not pooled
        }
      }
    }
    return bytes;
  }

  /** Retained size of a pooled array, matching {@link RamUsageEstimator} for its element type. */
  private static long pooledArrayBytes(Object array, int order) {
    int length;
    if (array instanceof int[]) {
      length = ((int[]) array).length;
    } else if (array instanceof long[]) {
      length = ((long[]) array).length;
    } else if (array instanceof double[]) {
      length = ((double[]) array).length;
    } else if (array instanceof float[]) {
      length = ((float[]) array).length;
    } else if (array instanceof boolean[]) {
      length = ((boolean[]) array).length;
    } else {
      length = ((Binary[]) array).length;
    }
    return RamUsageEstimator.alignObjectSize(
        RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) ARRAY_ELEMENT_BYTES[order] * length);
  }

  private static ToLongFunction<Object>[] createArraySizeCalculators() {
    ToLongFunction<Object>[] calculators = new ToLongFunction[TSDataType.values().length];
    calculators[TSDataType.BOOLEAN.serialize()] = a -> RamUsageEstimator.sizeOf((boolean[]) a);
    calculators[TSDataType.INT32.serialize()] = a -> RamUsageEstimator.sizeOf((int[]) a);
    calculators[TSDataType.DATE.serialize()] = calculators[TSDataType.INT32.serialize()];
    calculators[TSDataType.INT64.serialize()] = a -> RamUsageEstimator.sizeOf((long[]) a);
    calculators[TSDataType.TIMESTAMP.serialize()] = calculators[TSDataType.INT64.serialize()];
    calculators[TSDataType.FLOAT.serialize()] = a -> RamUsageEstimator.sizeOf((float[]) a);
    calculators[TSDataType.DOUBLE.serialize()] = a -> RamUsageEstimator.sizeOf((double[]) a);
    // Binary[] entries are cleared on return; only the shallow reference array belongs to the pool.
    calculators[TSDataType.TEXT.serialize()] = a -> RamUsageEstimator.shallowSizeOf((Binary[]) a);
    calculators[TSDataType.STRING.serialize()] = calculators[TSDataType.TEXT.serialize()];
    calculators[TSDataType.BLOB.serialize()] = calculators[TSDataType.TEXT.serialize()];
    calculators[TSDataType.OBJECT.serialize()] = calculators[TSDataType.TEXT.serialize()];
    return calculators;
  }

  // Each entry is guarded by the corresponding queue's monitor.
  private static final long[] POOLED_ARRAY_BYTES = new long[TSDataType.values().length];

  /** TSDataType#serialize() -> max size of ArrayDeque<Array>, VECTOR and UNKNOWN are ignored */
  private static final int[] LIMITS = new int[TSDataType.values().length];

  /** LIMITS should be updated if (TOTAL_ALLOCATION_REQUEST_COUNT.get() > limitUpdateThreshold) */
  private static long limitUpdateThreshold;

  /** TSDataType#serialize() -> count of allocation requests, VECTOR is ignored */
  private static final AtomicLong[] ALLOCATION_REQUEST_COUNTS =
      new AtomicLong[TSDataType.values().length];

  static {
    for (int i = 0; i < ALLOCATION_REQUEST_COUNTS.length; ++i) {
      ALLOCATION_REQUEST_COUNTS[i] = new AtomicLong(0);
    }
  }

  private static final AtomicLong TOTAL_ALLOCATION_REQUEST_COUNT = new AtomicLong(0);

  static {
    init();
  }

  private static void init() {
    LOGGER.info(
        StorageEngineMessages.BUFFERED_ARRAY_SIZE_THRESHOLD, POOLED_ARRAYS_MEMORY_THRESHOLD);

    // POOLED_ARRAYS_MEMORY_THRESHOLD = ∑(datatype[i].getDataTypeSize() * ARRAY_SIZE * LIMITS[i])
    // we init all LIMITS[i] with the same value, so we have
    // => LIMITS[i] = POOLED_ARRAYS_MEMORY_THRESHOLD / ARRAY_SIZE / ∑(datatype[i].getDataTypeSize())
    int totalDataTypeSize = 0;
    for (TSDataType dataType : TSDataType.values()) {
      // VECTOR and UNKNOWN are ignored
      if (dataType.equals(TSDataType.VECTOR) || dataType.equals(TSDataType.UNKNOWN)) {
        continue;
      }
      totalDataTypeSize += dataType.getDataTypeSize();
    }
    @SuppressWarnings("squid:S3518") // totalDataTypeSize can not be zero
    double limit = POOLED_ARRAYS_MEMORY_THRESHOLD / ARRAY_SIZE / totalDataTypeSize;
    Arrays.fill(LIMITS, (int) limit);

    // limitUpdateThreshold = ∑(LIMITS[i])
    limitUpdateThreshold = (long) ((TSDataType.values().length - 2) * limit);

    for (int i = 0; i < POOLED_ARRAYS.length; ++i) {
      if (POOLED_ARRAYS[i] == null) {
        POOLED_ARRAYS[i] = new ArrayDeque<>((int) limit);
      } else {
        synchronized (POOLED_ARRAYS[i]) {
          POOLED_ARRAYS[i].clear();
          POOLED_ARRAY_BYTES[i] = 0;
        }
      }
    }

    for (AtomicLong allocationRequestCount : ALLOCATION_REQUEST_COUNTS) {
      allocationRequestCount.set(0);
    }

    TOTAL_ALLOCATION_REQUEST_COUNT.set(0);
  }

  private PrimitiveArrayManager() {
    // Empty constructor
  }

  /**
   * Get or allocate primitive data lists according to type.
   *
   * @return an array
   */
  public static Object allocate(TSDataType dataType) {
    if (dataType.equals(TSDataType.VECTOR) || dataType.equals(TSDataType.UNKNOWN)) {
      throw new UnSupportedDataTypeException(dataType.name());
    }

    if (TOTAL_ALLOCATION_REQUEST_COUNT.get() > limitUpdateThreshold) {
      synchronized (TOTAL_ALLOCATION_REQUEST_COUNT) {
        if (TOTAL_ALLOCATION_REQUEST_COUNT.get() > limitUpdateThreshold) {
          updateLimits();
        }
      }
    }

    int order = dataType.serialize();

    ALLOCATION_REQUEST_COUNTS[order].incrementAndGet();
    TOTAL_ALLOCATION_REQUEST_COUNT.incrementAndGet();

    Object array;
    synchronized (POOLED_ARRAYS[order]) {
      array = POOLED_ARRAYS[order].poll();
      if (array != null) {
        POOLED_ARRAY_BYTES[order] -= pooledArrayBytes(array, order);
      }
    }
    StorageEngineMemoryMetrics.getInstance().incPamAllocation();
    if (array == null) {
      array = createPrimitiveArray(dataType);
      StorageEngineMemoryMetrics.getInstance().incPamAllocationFailure();
    }

    return array;
  }

  /**
   * Allocates {@code count} arrays of one type, borrowing as many as possible from the pool under
   * one lock and charging the allocation metrics once per batch. The returned arrays are all {@link
   * #ARRAY_SIZE} elements long.
   */
  public static Object[] allocateBatch(TSDataType dataType, int count) {
    if (count <= 0) {
      return new Object[0];
    }
    if (count == 1) {
      return new Object[] {allocate(dataType)};
    }
    if (dataType.equals(TSDataType.VECTOR) || dataType.equals(TSDataType.UNKNOWN)) {
      throw new UnSupportedDataTypeException(dataType.name());
    }

    if (TOTAL_ALLOCATION_REQUEST_COUNT.get() > limitUpdateThreshold) {
      synchronized (TOTAL_ALLOCATION_REQUEST_COUNT) {
        if (TOTAL_ALLOCATION_REQUEST_COUNT.get() > limitUpdateThreshold) {
          updateLimits();
        }
      }
    }

    int order = dataType.serialize();
    ALLOCATION_REQUEST_COUNTS[order].addAndGet(count);
    TOTAL_ALLOCATION_REQUEST_COUNT.addAndGet(count);

    Object[] arrays = new Object[count];
    int filled = 0;
    synchronized (POOLED_ARRAYS[order]) {
      ArrayDeque<Object> pool = POOLED_ARRAYS[order];
      while (filled < count) {
        Object array = pool.poll();
        if (array == null) {
          break;
        }
        POOLED_ARRAY_BYTES[order] -= pooledArrayBytes(array, order);
        arrays[filled++] = array;
      }
    }
    int missing = count - filled;
    while (filled < count) {
      arrays[filled++] = createPrimitiveArray(dataType);
    }

    StorageEngineMemoryMetrics metrics = StorageEngineMemoryMetrics.getInstance();
    metrics.incPamAllocation(count);
    if (missing > 0) {
      metrics.incPamAllocationFailure(missing);
    }
    return arrays;
  }

  private static void updateLimits() {
    // we want to update LIMITS[i] according to ratios[i]
    double[] ratios = new double[ALLOCATION_REQUEST_COUNTS.length];
    for (int i = 0; i < ALLOCATION_REQUEST_COUNTS.length; ++i) {
      ratios[i] =
          ALLOCATION_REQUEST_COUNTS[i].get() / (double) TOTAL_ALLOCATION_REQUEST_COUNT.get();
    }

    // initially we have:
    //   POOLED_ARRAYS_MEMORY_THRESHOLD = ∑(datatype[i].getDataTypeSize() * LIMITS[i]) * ARRAY_SIZE
    // we can find a number called limitBase which satisfies:
    //   LIMITS[i] = limitBase * ratios[i]

    // => POOLED_ARRAYS_MEMORY_THRESHOLD =
    //     limitBase * ∑(datatype[i].getDataTypeSize() * ratios[i]) * ARRAY_SIZE
    // => limitBase = POOLED_ARRAYS_MEMORY_THRESHOLD / ARRAY_SIZE
    //     / ∑(datatype[i].getDataTypeSize() * ratios[i])
    double weightedSumOfRatios = 0;
    for (TSDataType dataType : TSDataType.values()) {
      // VECTOR and UNKNOWN are ignored
      if (dataType.equals(TSDataType.VECTOR) || dataType.equals(TSDataType.UNKNOWN)) {
        continue;
      }
      weightedSumOfRatios += dataType.getDataTypeSize() * ratios[dataType.serialize()];
    }
    @SuppressWarnings("squid:S3518") // weightedSumOfRatios can not be zero
    double limitBase = POOLED_ARRAYS_MEMORY_THRESHOLD / ARRAY_SIZE / weightedSumOfRatios;

    // LIMITS[i] = limitBase * ratios[i]
    for (int i = 0; i < LIMITS.length; ++i) {
      int oldLimit = LIMITS[i];
      int newLimit = (int) (limitBase * ratios[i]);
      LIMITS[i] = newLimit;

      if (LOGGER.isDebugEnabled() && oldLimit != newLimit) {
        LOGGER.debug(
            StorageEngineMessages.STORAGE_LOG_LIMIT_OF_ARRAY_DEQUE_SIZE_UPDATED_05DBA95E,
            TSDataType.deserialize((byte) i).name(),
            oldLimit,
            newLimit);
      }
    }

    long oldLimitUpdateThreshold = limitUpdateThreshold;
    // limitUpdateThreshold = ∑(LIMITS[i])
    limitUpdateThreshold = 0;
    for (int limit : LIMITS) {
      limitUpdateThreshold += limit;
    }
    if (LOGGER.isDebugEnabled() && oldLimitUpdateThreshold != limitUpdateThreshold) {
      LOGGER.debug(
          StorageEngineMessages
              .STORAGE_LOG_LIMITUPDATETHRESHOLD_OF_PRIMITIVEARRAYMANAGER_UPDATED_394801AE,
          oldLimitUpdateThreshold,
          limitUpdateThreshold);
    }

    for (AtomicLong allocationRequestCount : ALLOCATION_REQUEST_COUNTS) {
      allocationRequestCount.set(0);
    }

    TOTAL_ALLOCATION_REQUEST_COUNT.set(0);
  }

  private static Object createPrimitiveArray(TSDataType dataType) {
    switch (dataType) {
      case BOOLEAN:
        return new boolean[ARRAY_SIZE];
      case INT32:
      case DATE:
        return new int[ARRAY_SIZE];
      case INT64:
      case TIMESTAMP:
        return new long[ARRAY_SIZE];
      case FLOAT:
        return new float[ARRAY_SIZE];
      case DOUBLE:
        return new double[ARRAY_SIZE];
      case TEXT:
      case STRING:
      case BLOB:
      case OBJECT:
        return new Binary[ARRAY_SIZE];
      default:
        return TypeServices.StorageEngine.PRIMITIVE_ARRAY_ALLOCATOR_SERVICE
            .call(Type.fromTsDataType(dataType))
            .apply(ARRAY_SIZE);
    }
  }

  /**
   * This method is called when bringing back data array
   *
   * @param array data array to be released
   */
  public static void release(Object array) {
    int order;
    if (array instanceof boolean[]) {
      order = TSDataType.BOOLEAN.serialize();
    } else if (array instanceof int[]) {
      order = TSDataType.INT32.serialize();
    } else if (array instanceof long[]) {
      order = TSDataType.INT64.serialize();
    } else if (array instanceof float[]) {
      order = TSDataType.FLOAT.serialize();
    } else if (array instanceof double[]) {
      order = TSDataType.DOUBLE.serialize();
    } else if (array instanceof Binary[]) {
      Arrays.fill((Binary[]) array, null);
      order = TSDataType.TEXT.serialize();
    } else {
      throw new UnSupportedDataTypeException(array.getClass().toString());
    }

    StorageEngineMemoryMetrics.getInstance().incPamRelease();
    synchronized (POOLED_ARRAYS[order]) {
      ArrayDeque<Object> arrays = POOLED_ARRAYS[order];
      if (arrays.size() < LIMITS[order]) {
        arrays.add(array);
        POOLED_ARRAY_BYTES[order] += pooledArrayBytes(array, order);
      } else {
        StorageEngineMemoryMetrics.getInstance().incPamReleaseFailure();
      }
    }
  }

  public static IMemoryBlock getMemoryBlock() {
    return POOLED_ARRAYS_MEMORY_BLOCK;
  }

  private static long getPooledArrayMemoryInBytes(int order) {
    if (order == POOLED_ARRAYS.length) {
      return 0;
    }
    // Hold every queue lock in ascending order for a linearizable total. Borrow/return paths
    // hold only one queue lock and never call this method or the memory manager.
    synchronized (POOLED_ARRAYS[order]) {
      return POOLED_ARRAY_BYTES[order] + getPooledArrayMemoryInBytes(order + 1);
    }
  }

  public static void close() {
    init();
  }

  /**
   * Get primitive data lists according to data type and size, only for TVList's sorting
   *
   * @param dataType data type
   * @param size needed capacity
   * @return an array of primitive data arrays
   */
  public static Object createDataListsByType(TSDataType dataType, int size) {
    int arrayNumber = getArrayRowCount(size);
    IntFunction<Object> arrayAllocator =
        TypeServices.StorageEngine.PRIMITIVE_ARRAY_ALLOCATOR_SERVICE.call(
            Type.fromTsDataType(dataType));
    Object[] dataLists =
        (Object[]) Array.newInstance(arrayAllocator.apply(0).getClass(), arrayNumber);
    Arrays.setAll(dataLists, index -> arrayAllocator.apply(ARRAY_SIZE));
    return dataLists;
  }

  public static int getArrayRowCount(int size) {
    return size / ARRAY_SIZE + (size % ARRAY_SIZE == 0 ? 0 : 1);
  }
}
