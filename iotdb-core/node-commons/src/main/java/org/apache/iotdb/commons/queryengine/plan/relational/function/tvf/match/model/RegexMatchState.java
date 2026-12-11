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

import org.apache.iotdb.commons.i18n.QueryMessages;
import org.apache.iotdb.udf.api.exception.UDFException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.MatchConfig.CALC_SE_USING_MORE_MEMORY;
import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.MatchConfig.MAX_REGEX_ACTIVE_STATES;
import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.MatchConfig.SHAPE_TOLERANCE;

public class RegexMatchState {

  private final Section patternStartSection;

  private final List<Section> dataSectionList = new ArrayList<>();

  // Lockstep NFA frontier (all states in activeStates are aligned at the same data section index).
  private List<PathState> activeStates = new ArrayList<>(4);
  private List<PathState> nextStates = new ArrayList<>(4);

  private final List<MatchRecord> matchResult = new ArrayList<>();

  // All active paths in this RegexMatchState cover the exact same data prefix [0..stepIdx],
  // so data bounds are shared once per RegexMatchState.
  private double dataMaxHeight = 0.0;
  private double dataMinHeight = 0.0;
  private double dataMaxWidth = 0.0;
  private double dataMinWidth = 0.0;

  public RegexMatchState(Section patternStartSection) {
    this.patternStartSection = patternStartSection;
  }

  public List<MatchRecord> getMatchResult() {
    return matchResult;
  }

  public List<Section> getDataSectionList() {
    return dataSectionList;
  }

  private void updateDataBounds(Section section, int stepIdx) {
    if (stepIdx == 0) {
      dataMaxHeight = section.getMaxHeight();
      dataMinHeight = section.getMinHeight();
      dataMaxWidth = section.getMaxWidth();
      dataMinWidth = section.getMinWidth();
    } else {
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
  }

  private void calcMatchValue(
      PathState state,
      Section finalPatternSection,
      int stepIdx,
      double smoothValue,
      double threshold) {
    double dataHeight = dataMaxHeight - dataMinHeight;
    double patternHeight = state.patternMaxHeight - state.patternMinHeight;
    double heightNumerator = dataHeight == 0 ? smoothValue : dataHeight;
    double heightDenominator = patternHeight == 0 ? smoothValue : patternHeight;
    double globalHeightRatio = heightDenominator == 0 ? 1.0 : heightNumerator / heightDenominator;

    double dataWidth = dataMaxWidth - dataMinWidth;
    double patternWidth = state.patternMaxWidth - state.patternMinWidth;
    double globalWidthRatio = patternWidth == 0 ? 1.0 : dataWidth / patternWidth;

    double heightNorm = dataHeight == 0 ? smoothValue : dataHeight;
    double matchValue = 0.0;
    Section[] prefixSections = state.pathBuffer == null ? null : state.pathBuffer.sections;

    for (int i = 0; i <= stepIdx; i++) {
      Section patternSection = (i == stepIdx) ? finalPatternSection : prefixSections[i];
      Section dataSection = dataSectionList.get(i);

      double localWidthRatio =
          dataSection.getWidthBound() / (patternSection.getWidthBound() * globalWidthRatio);

      double localHeightUp = Math.max(dataSection.getHeightBound(), smoothValue);
      double localHeightDown =
          Math.max(patternSection.getHeightBound() * globalHeightRatio, smoothValue);
      double localHeightRatio =
          (localHeightUp == 0 && localHeightDown == 0) ? 1.0 : localHeightUp / localHeightDown;

      double logWidth = Math.log(localWidthRatio);
      double logHeight = Math.log(localHeightRatio);
      double led = logWidth * logWidth + logHeight * logHeight;

      double shapeError = 0.0;
      boolean canCacheSe =
          CALC_SE_USING_MORE_MEMORY
              && (patternSection.getHeightBound() == 0
                  || patternSection.getHeightBound() * globalHeightRatio >= smoothValue);
      double cachedSe =
          canCacheSe ? dataSection.getCachedShapeError(patternSection.getId()) : Double.NaN;
      if (!Double.isNaN(cachedSe)) {
        shapeError = heightNorm == 0 ? 0.0 : cachedSe / heightNorm;
      } else {
        double heightScale = globalHeightRatio * localHeightRatio;
        double alignHeightDiff = patternSection.getY(0) * heightScale - dataSection.getY(0);

        int dataPointNum = dataSection.getPointCount() - 1;
        int patternPointNum = patternSection.getPointCount() - 1;
        double numRatio = ((double) patternPointNum) / ((double) dataPointNum);

        for (int p = 1; p <= dataPointNum; p++) {
          double patternIndex = p * numRatio;
          int leftIndex = (int) patternIndex;
          double leftRatio = patternIndex - leftIndex;
          int rightIndex = leftIndex >= patternPointNum ? patternPointNum : leftIndex + 1;
          double rightRatio = 1.0 - leftRatio;
          double pointHeight =
              patternSection.getY(leftIndex) * rightRatio
                  + patternSection.getY(rightIndex) * leftRatio;

          shapeError += Math.abs(pointHeight * heightScale - alignHeightDiff - dataSection.getY(p));
        }

        double seDenominator = heightNorm * dataPointNum;
        shapeError = seDenominator == 0 ? 0.0 : shapeError / seDenominator;

        if (canCacheSe) {
          dataSection.cacheShapeError(patternSection.getId(), shapeError * heightNorm);
        }
      }

      matchValue = matchValue + led + shapeError;
      if (matchValue > threshold || Double.isNaN(matchValue)) {
        return;
      }
    }

    matchResult.add(new MatchRecord(stepIdx, matchValue));
  }

  private static void checkActiveStateLimit(int nextSize) {
    if (nextSize > MAX_REGEX_ACTIVE_STATES) {
      throw new UDFException(
          String.format(
              QueryMessages
                  .EXCEPTION_PATTERN_MATCH_EXCEEDED_MAXIMUM_ACTIVE_REGEX_STATES_ARG_CONSIDER_SPECIFYING_A_SMALLER_WIDTH_HEIGHT_BOUND_OR_SIMPLIFYING_NESTED_REPETITION_GROUPS_1E5488A6,
              MAX_REGEX_ACTIVE_STATES));
    }
  }

  /**
   * Advances all active NFA paths by one data section.
   *
   * @return {@code true} if no active paths remain (this start position is finished), {@code false}
   *     if at least one path is alive and waiting for the next section.
   */
  public boolean addSection(
      Section section,
      double heightLimit,
      double widthLimit,
      double smoothValue,
      double threshold) {
    int stepIdx = dataSectionList.size();
    dataSectionList.add(section);
    updateDataBounds(section, stepIdx);

    if ((dataMaxHeight - dataMinHeight) > heightLimit
        || (dataMaxWidth - dataMinWidth) > widthLimit) {
      activeStates.clear();
      return true;
    }

    if (stepIdx == 0) {
      if (patternStartSection.getSign() == 2) {
        List<Section> starts = patternStartSection.getNextSectionList();
        for (int i = starts.size() - 1; i >= 0; i--) {
          Section s = starts.get(i);
          if (s.getSign() == section.getSign() || SHAPE_TOLERANCE > 0) {
            checkActiveStateLimit(activeStates.size() + 1);
            activeStates.add(new PathState(s));
          }
        }
      } else {
        if (patternStartSection.getSign() == section.getSign() || SHAPE_TOLERANCE > 0) {
          checkActiveStateLimit(activeStates.size() + 1);
          activeStates.add(new PathState(patternStartSection));
        }
      }
    }

    nextStates.clear();
    boolean dataIsFinal = section.isFinal();

    for (int i = 0; i < activeStates.size(); i++) {
      if ((i & 1023) == 0 && Thread.currentThread().isInterrupted()) {
        throw new UDFException(
            QueryMessages.EXCEPTION_PATTERN_MATCH_EXECUTION_WAS_INTERRUPTED_F2C6068F);
      }
      PathState state = activeStates.get(i);
      if (!state.checkSign(section)) {
        state.releasePath();
        continue;
      }

      Section curPattern = state.patternSection;
      List<Section> nextList = dataIsFinal ? null : curPattern.getNextSectionList();
      boolean hasNext = nextList != null && !nextList.isEmpty();

      if (curPattern.isFinal()) {
        calcMatchValue(state, curPattern, stepIdx, smoothValue, threshold);
      }

      if (!hasNext) {
        state.releasePath();
        continue;
      }

      int nextCount = nextList.size();
      checkActiveStateLimit(nextStates.size() + nextCount);

      PathBuffer buf = state.ensureWritablePath(stepIdx);
      buf.set(stepIdx, curPattern);

      if (nextCount == 1) {
        state.advance(nextList.get(0));
        nextStates.add(state);
      } else {
        // Spawn copies for all but the last branch; reuse current state for the last branch.
        // All siblings share buf via ref-counting so dying exit branches release before continuing
        // loop branches write at stepIdx + 1.
        for (int j = 0; j < nextCount - 1; j++) {
          nextStates.add(new PathState(nextList.get(j), buf, state));
        }
        state.advance(nextList.get(nextCount - 1));
        nextStates.add(state);
      }
    }

    List<PathState> tmp = activeStates;
    activeStates = nextStates;
    nextStates = tmp;
    nextStates.clear();

    return activeStates.isEmpty();
  }

  public static final class MatchRecord {
    private final int dataSectionIndex;
    private final double matchValue;

    public MatchRecord(int dataSectionIndex, double matchValue) {
      this.dataSectionIndex = dataSectionIndex;
      this.matchValue = matchValue;
    }

    public int getDataSectionIndex() {
      return dataSectionIndex;
    }

    public double getMatchValue() {
      return matchValue;
    }
  }

  /**
   * Reference-counted flat prefix array shared across sibling branches until a continuing branch
   * writes. Enables O(1) in-place append on single-continuing loops and direct forward indexing in
   * {@link #calcMatchValue} for immediate threshold early-exit.
   */
  private static final class PathBuffer {
    Section[] sections;
    int refCount;

    PathBuffer(int initialCapacity) {
      this.sections = new Section[initialCapacity];
      this.refCount = 1;
    }

    private PathBuffer(Section[] sections) {
      this.sections = sections;
      this.refCount = 1;
    }

    void set(int index, Section section) {
      if (index >= sections.length) {
        sections = Arrays.copyOf(sections, Math.max(index + 1, sections.length << 1));
      }
      sections[index] = section;
    }

    PathBuffer copyPrefix(int length) {
      int newCap = Math.max(16, Integer.highestOneBit(Math.max(length, 1)) << 1);
      Section[] copy = new Section[newCap];
      System.arraycopy(sections, 0, copy, 0, length);
      return new PathBuffer(copy);
    }
  }

  private static final class PathState {
    Section patternSection;
    PathBuffer pathBuffer;

    double patternMaxHeight;
    double patternMinHeight;
    double patternMaxWidth;
    double patternMinWidth;

    int shapeNotMatch;

    PathState(Section startPatternSection) {
      this.patternSection = startPatternSection;
      this.pathBuffer = null;
      this.patternMaxHeight = startPatternSection.getMaxHeight();
      this.patternMinHeight = startPatternSection.getMinHeight();
      this.patternMaxWidth = startPatternSection.getMaxWidth();
      this.patternMinWidth = startPatternSection.getMinWidth();
      this.shapeNotMatch = 0;
    }

    PathState(Section nextPatternSection, PathBuffer sharedBuffer, PathState source) {
      this.patternSection = nextPatternSection;
      this.pathBuffer = sharedBuffer;
      sharedBuffer.refCount++;
      this.patternMaxHeight = source.patternMaxHeight;
      this.patternMinHeight = source.patternMinHeight;
      this.patternMaxWidth = source.patternMaxWidth;
      this.patternMinWidth = source.patternMinWidth;
      this.shapeNotMatch = source.shapeNotMatch;
      updatePatternBounds(nextPatternSection);
    }

    PathBuffer ensureWritablePath(int stepIdx) {
      if (pathBuffer == null) {
        pathBuffer = new PathBuffer(Math.max(16, stepIdx + 1));
        return pathBuffer;
      }
      if (pathBuffer.refCount == 1) {
        return pathBuffer;
      }
      PathBuffer copy = pathBuffer.copyPrefix(stepIdx);
      pathBuffer.refCount--;
      pathBuffer = copy;
      return copy;
    }

    void releasePath() {
      if (pathBuffer != null) {
        pathBuffer.refCount--;
        pathBuffer = null;
      }
    }

    void advance(Section nextPatternSection) {
      this.patternSection = nextPatternSection;
      updatePatternBounds(nextPatternSection);
    }

    boolean checkSign(Section section) {
      if (section.getSign() == patternSection.getSign()) {
        return true;
      }
      shapeNotMatch++;
      return shapeNotMatch <= SHAPE_TOLERANCE;
    }

    private void updatePatternBounds(Section section) {
      if (section.getMaxHeight() > patternMaxHeight) {
        patternMaxHeight = section.getMaxHeight();
      }
      if (section.getMinHeight() < patternMinHeight) {
        patternMinHeight = section.getMinHeight();
      }
      if (section.getMaxWidth() > patternMaxWidth) {
        patternMaxWidth = section.getMaxWidth();
      }
      if (section.getMinWidth() < patternMinWidth) {
        patternMinWidth = section.getMinWidth();
      }
    }
  }
}
