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
import java.util.Collections;
import java.util.List;

import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.MatchConfig.SHAPE_TOLERANCE;

public class MatchState {
  private double matchValue = 0.0;
  private boolean isFinish = false;

  // Lazily allocated only when a candidate reaches the final pattern section and is scored.
  private List<Section> dataSectionList = null;

  private int patternIndex = 0;

  private final int startSectionId;

  private int shapeNotMatch;

  private double dataMaxHeight;
  private double dataMinHeight;
  private double dataMaxWidth;
  private double dataMinWidth;

  // this is the Gx and Gy in the paper
  private double globalWidthRatio = 0.0;
  private double globalHeightRatio = 0.0;

  /** Creates a MatchState already initialized with its first matched data section (index 0). */
  public MatchState(Section firstDataSection, int initialShapeNotMatch) {
    this.startSectionId = firstDataSection.getId();
    this.shapeNotMatch = initialShapeNotMatch;
    this.dataMaxHeight = firstDataSection.getMaxHeight();
    this.dataMinHeight = firstDataSection.getMinHeight();
    this.dataMaxWidth = firstDataSection.getMaxWidth();
    this.dataMinWidth = firstDataSection.getMinWidth();
  }

  public List<Section> getDataSectionList() {
    return dataSectionList == null ? Collections.emptyList() : dataSectionList;
  }

  public int getPatternIndex() {
    return patternIndex;
  }

  public boolean isFinish() {
    return isFinish;
  }

  public double getMatchValue() {
    return matchValue;
  }

  public int getStartSectionId() {
    return startSectionId;
  }

  public void advancePatternIndex() {
    this.patternIndex++;
  }

  // Used in constant automaton, where no path history needs to be recorded until scoring.
  public boolean checkSign(Section dataSection, Section expectedPatternSection) {
    if (dataSection.getSign() == expectedPatternSection.getSign()) {
      updateDataBounds(dataSection);
      return true;
    }

    shapeNotMatch++;
    if (shapeNotMatch <= SHAPE_TOLERANCE) {
      updateDataBounds(dataSection);
      return true;
    }

    return false;
  }

  private void updateDataBounds(Section section) {
    if (section.getMaxHeight() > dataMaxHeight) {
      dataMaxHeight = section.getMaxHeight();
    }
    if (section.getMinHeight() < dataMinHeight) {
      dataMinHeight = section.getMinHeight();
    }
    if (section.getMaxWidth() > dataMaxWidth) {
      dataMaxWidth = section.getMaxWidth();
    }
    if (section.getMinWidth() < dataMinWidth) {
      dataMinWidth = section.getMinWidth();
    }
  }

  public double getDataHeightBound() {
    return dataMaxHeight - dataMinHeight;
  }

  public double getDataWidthBound() {
    return dataMaxWidth - dataMinWidth;
  }

  public void calcGlobalRatio(double patternHeight, double patternWidth, double smoothValue) {
    double dataHeight = dataMaxHeight - dataMinHeight;
    double heightNumerator = dataHeight == 0 ? smoothValue : dataHeight;
    double heightDenominator = patternHeight == 0 ? smoothValue : patternHeight;
    globalHeightRatio = heightDenominator == 0 ? 1.0 : heightNumerator / heightDenominator;
    double dataWidth = dataMaxWidth - dataMinWidth;
    globalWidthRatio = patternWidth == 0 ? 1.0 : dataWidth / patternWidth;
  }

  public void prepareForScoring(int expectedSectionCount) {
    this.matchValue = 0.0;
    this.isFinish = false;
    this.dataSectionList = new ArrayList<>(expectedSectionCount);
  }

  public boolean calcOneSectionMatchValue(
      Section patternSection, Section section, double smoothValue, double threshold) {

    // calc the LED
    // this is the Rx and Ry in the paper
    double localWidthRatio =
        section.getWidthBound() / (patternSection.getWidthBound() * globalWidthRatio);

    // smooth value is used to avoid the zero division
    double localHeightUp = Math.max(section.getHeightBound(), smoothValue);
    double localHeightDown =
        Math.max(patternSection.getHeightBound() * globalHeightRatio, smoothValue);
    // When both are 0 (both sections are flat with smooth=0), ratio is 1.0 (perfect match)
    double localHeightRatio =
        (localHeightUp == 0 && localHeightDown == 0) ? 1.0 : localHeightUp / localHeightDown;

    double logWidth = Math.log(localWidthRatio);
    double logHeight = Math.log(localHeightRatio);
    double led = logWidth * logWidth + logHeight * logHeight;

    // calc the SE
    // align the first point or the centroid, it's same because the calculation is just an avg
    // function, no matter where the align point is
    double heightScale = globalHeightRatio * localHeightRatio;
    double alignHeightDiff = patternSection.getY(0) * heightScale - section.getY(0);

    // linear interpolation to align the x-axis of all points in patternSection to dataSection
    int dataPointNum = section.getPointCount() - 1;
    int patternPointNum = patternSection.getPointCount() - 1;

    double numRatio = ((double) patternPointNum) / ((double) dataPointNum);

    double shapeError = 0.0;

    for (int i = 1; i <= dataPointNum; i++) {
      double pointHeight = getPointHeight(patternSection, i, numRatio, patternPointNum);

      shapeError += Math.abs(pointHeight * heightScale - alignHeightDiff - section.getY(i));
    }

    double dataHeight = dataMaxHeight - dataMinHeight;
    double heightNorm = dataHeight == 0 ? smoothValue : dataHeight;
    double seDenominator = heightNorm * dataPointNum;
    shapeError = seDenominator == 0 ? 0 : shapeError / seDenominator;

    // calc the match value for a section
    matchValue = matchValue + led + shapeError;

    dataSectionList.add(section);

    if (patternSection.isFinal() && matchValue <= threshold) {
      isFinish = true;
    }

    return isFinish || matchValue > threshold || Double.isNaN(matchValue);
  }

  private static double getPointHeight(
      Section patternSection, int i, double numRatio, int patternPointNum) {
    double patternIndex = i * numRatio;
    int leftIndex = (int) patternIndex;
    double leftRatio = patternIndex - leftIndex;
    int rightIndex = leftIndex >= patternPointNum ? patternPointNum : leftIndex + 1;
    double rightRatio = 1.0 - leftRatio;
    // the heightValue is a weighted avg about the index near num
    return patternSection.getY(leftIndex) * rightRatio
        + patternSection.getY(rightIndex) * leftRatio;
  }
}
