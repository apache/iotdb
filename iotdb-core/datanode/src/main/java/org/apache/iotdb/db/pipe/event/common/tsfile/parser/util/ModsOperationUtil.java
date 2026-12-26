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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.util;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.AlignedPath;
import org.apache.iotdb.commons.path.PatternTreeMap;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.CompactionPathUtils;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.utils.ModificationUtils;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.tsfile.file.metadata.IDeviceID;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Utility class for handling mods operations during TsFile parsing. Supports mods processing logic
 * for both tree model and table model.
 */
public class ModsOperationUtil {

  private ModsOperationUtil() {
    // Utility class, no instantiation allowed
  }

  /**
   * Load all modifications from TsFile and build PatternTreeMap
   *
   * @param tsFile TsFile file
   * @return PatternTreeMap containing all modifications
   */
  public static PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer>
      loadModificationsFromTsFile(File tsFile) {
    PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications =
        PatternTreeMapFactory.getModsPatternTreeMap();

    try {
      ModificationFile.readAllModifications(tsFile, true)
          .forEach(
              modification -> modifications.append(modification.keyOfPatternTree(), modification));
    } catch (Exception e) {
      throw new PipeException(
          DataNodePipeMessages.FAILED_TO_LOAD_MODIFICATIONS_FROM_TSFILE + tsFile.getPath(), e);
    }

    return modifications;
  }

  /**
   * Check if data in the specified time range is completely deleted by mods Different logic for
   * tree model and table model
   *
   * @param deviceID device ID
   * @param measurementID measurement ID
   * @param startTime start time
   * @param endTime end time
   * @param modifications modification records
   * @param isTableModel whether the device belongs to table model
   * @return true if data is completely deleted, false otherwise
   */
  public static boolean isAllDeletedByMods(
      IDeviceID deviceID,
      String measurementID,
      long startTime,
      long endTime,
      PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications,
      boolean isTableModel) {
    if (modifications == null || modifications.isEmpty()) {
      return false;
    }

    final List<ModEntry> mods =
        getOverlappedMods(deviceID, measurementID, modifications, isTableModel);
    if (mods == null || mods.isEmpty()) {
      return false;
    }

    // Different logic for tree model and table model
    final List<ModEntry> relevant = new ArrayList<>();
    for (final ModEntry modification : mods) {
      if (isTableModel
          && (!modification.affects(deviceID) || !modification.affects(measurementID))) {
        continue;
      }
      relevant.add(modification);
    }
    return coversRange(relevant, startTime, endTime);
  }

  /**
   * Initialize mods mapping for specified measurement list
   *
   * @param deviceID device ID
   * @param measurements measurement list
   * @param modifications modification records
   * @param isTableModel whether the device belongs to table model
   * @return mapping from measurement ID to mods list and index
   */
  public static List<ModsInfo> initializeMeasurementMods(
      IDeviceID deviceID,
      List<String> measurements,
      PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications,
      boolean isTableModel) {

    final List<ModsInfo> modsInfos = new ArrayList<>(measurements.size());
    if (modifications == null || modifications.isEmpty()) {
      // No modifications: every column gets an empty one, without building a path per column
      for (int i = 0; i < measurements.size(); ++i) {
        modsInfos.add(new ModsInfo(Collections.emptyList(), 0));
      }
      return modsInfos;
    }

    for (final String measurement : measurements) {
      final List<ModEntry> mods =
          getOverlappedMods(deviceID, measurement, modifications, isTableModel);
      if (mods == null || mods.isEmpty()) {
        // No mods, use empty list and index 0
        modsInfos.add(new ModsInfo(Collections.emptyList(), 0));
        continue;
      }

      // Sort by time range for efficient lookup
      // Different filtering logic for tree model and table model
      final List<ModEntry> filteredMods;
      if (isTableModel) {
        // For table model: filter modifications that affect the device
        filteredMods =
            mods.stream()
                .filter(
                    modification ->
                        modification.affects(deviceID) && modification.affects(measurement))
                .collect(Collectors.toList());
      } else {
        // For tree model: no additional filtering needed
        filteredMods = mods;
      }
      // Store sorted mods and start index
      modsInfos.add(new ModsInfo(sortAndMergeByTime(filteredMods), 0));
    }

    return modsInfos;
  }

  /**
   * Initialize the mods of the time column of a device, which are the deletions that are not
   * restricted to some measurements and thus delete the rows as a whole. The parser drops the rows
   * deleted like this, exactly like a query on the TsFile, which applies those mods to the time
   * column and filters the rows by the time column, does not return them either.
   *
   * @param deviceID device ID
   * @param modifications modification records
   * @param isTableModel whether the device belongs to table model
   * @return mods information of the time column, whose mods list is empty if no row is deleted
   */
  public static ModsInfo initializeTimeMods(
      final IDeviceID deviceID,
      final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications,
      final boolean isTableModel) {
    if (modifications == null || modifications.isEmpty()) {
      return new ModsInfo(Collections.emptyList(), 0);
    }

    final List<ModEntry> mods =
        getOverlappedMods(deviceID, AlignedPath.VECTOR_PLACEHOLDER, modifications, isTableModel);
    if (mods == null || mods.isEmpty()) {
      return new ModsInfo(Collections.emptyList(), 0);
    }

    // A modification that is restricted to some measurements only deletes cells of the rows, so
    // only the modifications that affect every measurement are kept for the time column
    final List<ModEntry> filteredMods =
        mods.stream()
            .filter(modification -> modification.affectsAll(deviceID))
            .collect(Collectors.toList());
    return new ModsInfo(
        filteredMods.isEmpty() ? Collections.emptyList() : sortAndMergeByTime(filteredMods), 0);
  }

  private static List<ModEntry> getOverlappedMods(
      final IDeviceID deviceID,
      final String measurement,
      final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications,
      final boolean isTableModel) {
    try {
      return modifications.getOverlapped(
          CompactionPathUtils.getPath(deviceID, measurement, isTableModel));
    } catch (final IllegalPathException e) {
      throw new PipeException(e.getMessage(), e);
    }
  }

  /**
   * Whether the modification ranges cover every point of {@code [rangeStart, rangeEnd]} inside the
   * query window. The modification list is sorted and merged, so a binary search finds the first
   * overlapping range and the walk only needs to follow consecutive ranges.
   */
  public static boolean isRangeFullyDeleted(
      final ModsInfo info,
      final long rangeStart,
      final long rangeEnd,
      final long startTime,
      final long endTime) {
    if (info == null || info.getMods().isEmpty()) {
      return false;
    }
    final long from = Math.max(rangeStart, startTime);
    final long to = Math.min(rangeEnd, endTime);
    if (from > to) {
      return false;
    }
    final List<ModEntry> mods = info.getMods();
    int low = 0;
    int high = mods.size();
    while (low < high) {
      final int middle = (low + high) >>> 1;
      if (mods.get(middle).getTimeRange().getMax() < from) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    long next = from;
    for (int i = low; i < mods.size(); ++i) {
      final var range = mods.get(i).getTimeRange();
      if (range.getMin() > next) {
        return false;
      }
      if (range.getMax() >= to) {
        return true;
      }
      next = range.getMax() + 1;
    }
    return false;
  }

  /**
   * Whether any modification overlaps the given series. Runs on the in-memory pattern map and does
   * not read chunk metadata from the TsFile.
   */
  public static boolean hasOverlappingMods(
      final IDeviceID deviceID,
      final String measurementID,
      final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications,
      final boolean isTableModel) {
    if (modifications == null || modifications.isEmpty()) {
      return false;
    }
    final List<ModEntry> mods =
        getOverlappedMods(deviceID, measurementID, modifications, isTableModel);
    if (mods == null || mods.isEmpty()) {
      return false;
    }
    if (!isTableModel) {
      return true;
    }
    for (final ModEntry mod : mods) {
      if (mod.affects(deviceID) && mod.affects(measurementID)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Whether a modification deletes every measurement over the whole range, so the chunk can be
   * skipped.
   */
  public static boolean isAllDeletedByTimeMods(
      final IDeviceID deviceID,
      final long startTime,
      final long endTime,
      final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications,
      final boolean isTableModel) {
    if (modifications == null || modifications.isEmpty() || startTime > endTime) {
      return false;
    }
    final List<ModEntry> mods =
        getOverlappedMods(deviceID, AlignedPath.VECTOR_PLACEHOLDER, modifications, isTableModel);
    if (mods == null || mods.isEmpty()) {
      return false;
    }
    final List<ModEntry> relevant = new ArrayList<>(mods.size());
    for (final ModEntry mod : mods) {
      if (mod.affectsAll(deviceID)) {
        relevant.add(mod);
      }
    }
    return coversRange(relevant, startTime, endTime);
  }

  /**
   * Check if data at the specified time point is deleted
   *
   * @param time time point
   * @param modsInfo mods information containing mods list and current index
   * @return true if data is deleted, false otherwise
   */
  public static boolean isDelete(long time, ModsInfo modsInfo) {
    if (modsInfo == null) {
      return false;
    }

    final List<ModEntry> mods = modsInfo.getMods();
    if (mods == null || mods.isEmpty()) {
      return false;
    }

    int currentIndex = modsInfo.getCurrentIndex();
    if (currentIndex < 0) {
      return false;
    }

    // First, try to use the current index if it's valid
    if (currentIndex < mods.size()) {
      final ModEntry currentMod = mods.get(currentIndex);
      final long currentModStartTime = currentMod.getTimeRange().getMin();
      final long currentModEndTime = currentMod.getTimeRange().getMax();

      if (time < currentModStartTime) {
        // Time is before current mod, return false
        return false;
      } else if (time <= currentModEndTime) {
        // Time is within current mod range, return true
        return true;
      } else {
        // Time is after current mod, need to search forwards
        return searchAndCheckMod(mods, time, currentIndex + 1, modsInfo);
      }
    } else {
      // Current index is beyond array bounds, all mods have been processed
      markModsProcessed(modsInfo);
      return false;
    }
  }

  /**
   * Search for a mod using binary search and check if the time point is deleted
   *
   * @param mods sorted list of mods
   * @param time time point to search for
   * @param startIndex starting index for search
   * @param modsInfo mods information to update
   * @return true if data is deleted, false otherwise
   */
  private static boolean searchAndCheckMod(
      List<ModEntry> mods, long time, int startIndex, ModsInfo modsInfo) {
    int searchIndex = binarySearchMods(mods, time, startIndex);
    if (searchIndex >= mods.size()) {
      // All mods checked
      markModsProcessed(modsInfo);
      return false;
    }

    final ModEntry foundMod = mods.get(searchIndex);
    final long foundModStartTime = foundMod.getTimeRange().getMin();

    if (time < foundModStartTime) {
      modsInfo.setCurrentIndex(searchIndex);
      return false;
    }

    modsInfo.setCurrentIndex(searchIndex);
    return true;
  }

  private static boolean coversRange(
      final List<ModEntry> modifications, final long startTime, final long endTime) {
    if (modifications.isEmpty()) {
      return false;
    }
    // Both callers build a private filtered list; never sort the shared pattern-map result.
    modifications.sort(Comparator.comparing(ModEntry::getTimeRange));
    long covered = startTime;
    for (final ModEntry modification : modifications) {
      final long min = modification.getTimeRange().getMin();
      final long max = modification.getTimeRange().getMax();
      if (max < covered) {
        continue;
      }
      if (min > covered) {
        return false;
      }
      if (max >= endTime) {
        return true;
      }
      covered = max + 1;
    }
    return false;
  }

  /**
   * Sorts the modifications that were filtered for one cell by time and merges the ranges that
   * overlap or touch. {@link ModificationUtils#sortAndMerge} keeps the ranges apart when their
   * predicates differ, which leaves the maximum of the ranges non-monotonic, while the binary
   * search of {@link ModsInfo} relies on it. Once filtered, every entry deletes the same cell, so
   * the predicate does not need to be compared.
   */
  private static List<ModEntry> sortAndMergeByTime(final List<ModEntry> source) {
    if (source.size() <= 1) {
      return source;
    }
    // The list can come from a shared PatternTreeMap cache. Never sort it in place.
    final List<ModEntry> modifications = new ArrayList<>(source);
    modifications.sort(Comparator.comparing(ModEntry::getTimeRange));
    final List<ModEntry> merged = new ArrayList<>(modifications.size());
    ModEntry current = modifications.get(0).clone();
    for (int i = 1; i < modifications.size(); ++i) {
      final ModEntry next = modifications.get(i);
      if (ModificationUtils.canMerge(current.getTimeRange(), next.getTimeRange())) {
        current.getTimeRange().merge(next.getTimeRange());
      } else {
        merged.add(current);
        current = next.clone();
      }
    }
    merged.add(current);
    return merged;
  }

  /**
   * Moves the cursor past the end. The list is kept because later passes still need it.
   *
   * @param modsInfo mods information to update
   */
  private static void markModsProcessed(final ModsInfo modsInfo) {
    modsInfo.setCurrentIndex(modsInfo.getMods().size());
  }

  /**
   * Binary search to find the first mod that might contain the given time point. Returns the index
   * of the first mod where modStartTime <= time, or mods.size() if no such mod exists.
   *
   * @param mods sorted list of mods
   * @param time time point to search for
   * @param startIndex starting index for search (current index)
   * @return index of the first potential mod, or mods.size() if none found
   */
  private static int binarySearchMods(List<ModEntry> mods, long time, int startIndex) {
    int left = startIndex;
    int right = mods.size();

    while (left < right) {
      int mid = left + (right - left) / 2;
      final long max = mods.get(mid).getTimeRange().getMax();

      if (max < time) {
        left = mid + 1;
      } else {
        right = mid;
      }
    }

    return left;
  }

  /** Mods information wrapper class, containing mods list and current index */
  public static class ModsInfo {
    private List<ModEntry> mods;
    private int currentIndex;

    public ModsInfo(List<ModEntry> mods, int currentIndex) {
      this.mods = Objects.requireNonNull(mods);
      this.currentIndex = currentIndex;
    }

    public List<ModEntry> getMods() {
      return mods;
    }

    public void setMods(List<ModEntry> newMods) {
      this.mods = newMods;
    }

    public int getCurrentIndex() {
      return currentIndex;
    }

    public void setCurrentIndex(int newIndex) {
      this.currentIndex = newIndex;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (o == null || getClass() != o.getClass()) return false;
      ModsInfo modsInfo = (ModsInfo) o;
      return Objects.equals(mods, modsInfo.mods)
          && Objects.equals(currentIndex, modsInfo.currentIndex);
    }

    @Override
    public int hashCode() {
      return Objects.hash(mods, currentIndex);
    }

    @Override
    public String toString() {
      return "ModsInfo{" + "mods=" + mods + ", currentIndex=" + currentIndex + '}';
    }
  }
}
