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

package org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.model;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class Section {
  private static final int DEFAULT_INITIAL_CAPACITY = 4;

  private double sign; // enum -1, 0, 1 (or 2 for virtual start section in regex automaton)

  private double[] xs;
  private double[] ys;
  private long[] indices;
  private int pointCount = 0;

  private double maxHeight = 0.0;
  private int maxHeightIndex = 0;
  private double minHeight = 0.0;
  private int minHeightIndex = 0;
  private double maxWidth = 0.0;
  private double minWidth = 0.0;

  private boolean isFinal = false;
  private boolean isVisited = false;

  private int id = 0;

  // Lazily allocated primitive cache for SE * heightNorm keyed by pattern section id (regex mode).
  private double[] calcResult = null;
  // Lazily allocated automaton edges (null for data sections).
  private List<Section> nextSectionList = null;
  private List<Section> prevSectionList = null;

  public Section(double sign) {
    this(sign, DEFAULT_INITIAL_CAPACITY);
  }

  public Section(double sign, int initialCapacity) {
    this.sign = sign;
    int cap = Math.max(initialCapacity, 0);
    if (cap > 0) {
      this.xs = new double[cap];
      this.ys = new double[cap];
      this.indices = new long[cap];
    }
  }

  public void setSign(double sign) {
    this.sign = sign;
  }

  public double getSign() {
    return sign;
  }

  private void ensureCapacity(int minCapacity) {
    if (xs == null) {
      int newCap = Math.max(DEFAULT_INITIAL_CAPACITY, minCapacity);
      xs = new double[newCap];
      ys = new double[newCap];
      indices = new long[newCap];
      return;
    }
    if (minCapacity > xs.length) {
      int newCap = Math.max(minCapacity, xs.length << 1);
      xs = Arrays.copyOf(xs, newCap);
      ys = Arrays.copyOf(ys, newCap);
      indices = Arrays.copyOf(indices, newCap);
    }
  }

  public void addPoint(double x, double y, long index) {
    ensureCapacity(pointCount + 1);
    int idx = pointCount++;
    xs[idx] = x;
    ys[idx] = y;
    indices[idx] = index;
    if (idx == 0) {
      maxHeight = y;
      minHeight = y;
      maxHeightIndex = 0;
      minHeightIndex = 0;
      maxWidth = x;
      minWidth = x;
    } else {
      if (y > maxHeight) {
        maxHeight = y;
        maxHeightIndex = idx;
      }
      if (y < minHeight) {
        minHeight = y;
        minHeightIndex = idx;
      }
      if (x > maxWidth) {
        maxWidth = x;
      }
      if (x < minWidth) {
        minWidth = x;
      }
    }
  }

  public void addPoint(Point point) {
    addPoint(point.x, point.y, point.index);
  }

  public int getPointCount() {
    return pointCount;
  }

  public double getX(int i) {
    return xs[i];
  }

  public double getY(int i) {
    return ys[i];
  }

  public long getPointIndex(int i) {
    return indices[i];
  }

  public long getFirstPointIndex() {
    return indices[0];
  }

  public double getMaxHeight() {
    return maxHeight;
  }

  public double getMinHeight() {
    return minHeight;
  }

  public double getHeightBound() {
    return pointCount == 0 ? 0.0 : maxHeight - minHeight;
  }

  public int getMaxHeightIndex() {
    return maxHeightIndex;
  }

  public int getMinHeightIndex() {
    return minHeightIndex;
  }

  public double getMaxWidth() {
    return maxWidth;
  }

  public double getMinWidth() {
    return minWidth;
  }

  public double getWidthBound() {
    return pointCount == 0 ? 0.0 : maxWidth - minWidth;
  }

  public List<Section> getNextSectionList() {
    return nextSectionList == null ? Collections.emptyList() : nextSectionList;
  }

  public List<Section> getOrCreateNextSectionList() {
    if (nextSectionList == null) {
      nextSectionList = new ArrayList<>(2);
    }
    return nextSectionList;
  }

  public void addNextSectionUnique(Section target, boolean prepend) {
    List<Section> list = getOrCreateNextSectionList();
    for (int i = 0; i < list.size(); i++) {
      if (list.get(i) == target) {
        return;
      }
    }
    if (prepend) {
      list.add(0, target);
    } else {
      list.add(target);
    }
  }

  public List<Section> getPrevSectionList() {
    return prevSectionList == null ? Collections.emptyList() : prevSectionList;
  }

  public void addPrevSectionUnique(Section source) {
    if (prevSectionList == null) {
      prevSectionList = new ArrayList<>(2);
    }
    for (int i = 0; i < prevSectionList.size(); i++) {
      if (prevSectionList.get(i) == source) {
        return;
      }
    }
    prevSectionList.add(source);
  }

  public void setIsFinal(boolean isFinal) {
    this.isFinal = isFinal;
  }

  public boolean isFinal() {
    return isFinal;
  }

  public void setId(int id) {
    this.id = id;
  }

  public int getId() {
    return id;
  }

  public void setIsVisited(boolean isVisited) {
    this.isVisited = isVisited;
  }

  public boolean isVisited() {
    return isVisited;
  }

  public double getCachedShapeError(int patternSectionId) {
    if (calcResult == null || patternSectionId < 0 || patternSectionId >= calcResult.length) {
      return Double.NaN;
    }
    return calcResult[patternSectionId];
  }

  public void cacheShapeError(int patternSectionId, double value) {
    if (patternSectionId < 0) {
      return;
    }
    if (calcResult == null) {
      int size = Math.max(patternSectionId + 1, 8);
      calcResult = new double[size];
      Arrays.fill(calcResult, Double.NaN);
    } else if (patternSectionId >= calcResult.length) {
      int oldLen = calcResult.length;
      int newLen = Math.max(patternSectionId + 1, oldLen << 1);
      calcResult = Arrays.copyOf(calcResult, newLen);
      Arrays.fill(calcResult, oldLen, newLen, Double.NaN);
    }
    calcResult[patternSectionId] = value;
  }

  public Section copy() {
    Section section = new Section(this.sign, this.pointCount);
    if (this.pointCount > 0) {
      System.arraycopy(this.xs, 0, section.xs, 0, this.pointCount);
      System.arraycopy(this.ys, 0, section.ys, 0, this.pointCount);
      System.arraycopy(this.indices, 0, section.indices, 0, this.pointCount);
      section.pointCount = this.pointCount;
      section.maxHeight = this.maxHeight;
      section.maxHeightIndex = this.maxHeightIndex;
      section.minHeight = this.minHeight;
      section.minHeightIndex = this.minHeightIndex;
      section.maxWidth = this.maxWidth;
      section.minWidth = this.minWidth;
    }
    return section;
  }

  public boolean canConcatFlat(Section other, double smoothValue) {
    double combinedMax = Math.max(this.maxHeight, other.maxHeight);
    double combinedMin = Math.min(this.minHeight, other.minHeight);
    return (combinedMax - combinedMin) <= smoothValue;
  }

  // address while reading data from database, only have sign, points, height, width
  public List<Section> concat(Section section, double smoothValue) {
    List<Section> concatResult = new ArrayList<>(3);

    double combinedMax = Math.max(this.maxHeight, section.maxHeight);
    double combinedMin = Math.min(this.minHeight, section.minHeight);
    if ((combinedMax - combinedMin) <= smoothValue) {
      combine(section);
      concatResult.add(this);
      return concatResult;
    }

    int indexFirst;
    int indexSecond;
    double midSign;
    // if combinedMax > this.maxHeight, the second one is higher than the first one -> up state
    if (combinedMax > this.maxHeight) {
      midSign = 1;
      indexFirst = this.minHeightIndex;
      indexSecond = section.maxHeightIndex;
    } else {
      midSign = -1;
      indexFirst = this.maxHeightIndex;
      indexSecond = section.minHeightIndex;
    }

    Section firstSection = new Section(this.sign, indexFirst + 1);
    for (int i = 0; i <= indexFirst; i++) {
      firstSection.addPoint(this.xs[i], this.ys[i], this.indices[i]);
    }

    int midSize = (this.pointCount - indexFirst) + Math.max(0, indexSecond);
    Section midSection = new Section(midSign, midSize);
    for (int i = indexFirst; i < this.pointCount; i++) {
      midSection.addPoint(this.xs[i], this.ys[i], this.indices[i]);
    }
    for (int i = 1; i <= indexSecond; i++) {
      midSection.addPoint(section.xs[i], section.ys[i], section.indices[i]);
    }

    Section secondSection = new Section(section.sign, section.pointCount - indexSecond);
    for (int i = indexSecond; i < section.pointCount; i++) {
      secondSection.addPoint(section.xs[i], section.ys[i], section.indices[i]);
    }

    if (firstSection.pointCount > 0) {
      concatResult.add(firstSection);
    }
    concatResult.add(midSection);
    if (secondSection.pointCount > 0) {
      concatResult.add(secondSection);
    }
    return concatResult;
  }

  // address while reading data from database, only have sign, points, height, width
  public void combine(Section section) {
    if (section.pointCount <= 1) {
      return;
    }
    ensureCapacity(this.pointCount + section.pointCount - 1);
    for (int i = 1; i < section.pointCount; i++) {
      addPoint(section.xs[i], section.ys[i], section.indices[i]);
    }
  }
}
