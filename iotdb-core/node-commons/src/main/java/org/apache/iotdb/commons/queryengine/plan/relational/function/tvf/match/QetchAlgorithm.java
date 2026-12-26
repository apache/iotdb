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

package org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match;

import org.apache.iotdb.commons.i18n.QueryMessages;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.model.MatchState;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.model.PatternSegment;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.model.Point;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.model.RegexMatchState;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.model.Section;
import org.apache.iotdb.udf.api.exception.UDFException;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.MatchConfig.GAP_TOLERANCE;
import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.MatchConfig.LINE_SECTION_TOLERANCE;
import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.MatchConfig.SHAPE_TOLERANCE;
import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.model.PatternSegment.tangent;

public class QetchAlgorithm {

  /** Immutable, thread-safe compiled pattern automaton that can be shared across partitions. */
  public static final class CompiledPattern {
    private final boolean isRegex;
    private final Section startSection;
    // Non-null only for constant (non-regex) patterns.
    private final Section[] constantSections;
    private final double constantPatternHeight;
    private final double constantPatternWidth;
    // Bitmask of valid starting signs: bit 0 -> -1, bit 1 -> 0, bit 2 -> +1.
    private final int validStartSignMask;

    private CompiledPattern(boolean isRegex, Section startSection, Section[] constantSections) {
      this.isRegex = isRegex;
      this.startSection = startSection;
      this.constantSections = constantSections;

      if (constantSections != null && constantSections.length > 0) {
        double maxH = constantSections[0].getMaxHeight();
        double minH = constantSections[0].getMinHeight();
        double maxW = constantSections[0].getMaxWidth();
        double minW = constantSections[0].getMinWidth();
        for (int i = 1; i < constantSections.length; i++) {
          Section s = constantSections[i];
          if (s.getMaxHeight() > maxH) {
            maxH = s.getMaxHeight();
          }
          if (s.getMinHeight() < minH) {
            minH = s.getMinHeight();
          }
          if (s.getMaxWidth() > maxW) {
            maxW = s.getMaxWidth();
          }
          if (s.getMinWidth() < minW) {
            minW = s.getMinWidth();
          }
        }
        this.constantPatternHeight = maxH - minH;
        this.constantPatternWidth = maxW - minW;
      } else {
        this.constantPatternHeight = 0.0;
        this.constantPatternWidth = 0.0;
      }

      int mask = 0;
      if (startSection.getSign() == 2) {
        for (Section s : startSection.getNextSectionList()) {
          mask |= signToBit(s.getSign());
        }
      } else {
        mask |= signToBit(startSection.getSign());
      }
      this.validStartSignMask = mask;
    }

    private static int signToBit(double sign) {
      if (sign < 0) {
        return 1;
      } else if (sign == 0) {
        return 2;
      } else {
        return 4;
      }
    }

    public boolean isRegex() {
      return isRegex;
    }

    boolean matchesStartSign(double sign) {
      return SHAPE_TOLERANCE > 0 || (validStartSignMask & signToBit(sign)) != 0;
    }
  }

  private long pointNum = -1;

  private boolean isNewDataSegment = true;

  private CompiledPattern compiledPattern = null;

  private double smoothValue = 0;
  private double threshold = 0;
  private double widthLimit = 0;
  private double heightLimit = 0;

  private boolean isPatternFromOrigin = false;

  private boolean hasLastPoint = false;
  private double lastPointX = 0.0;
  private double lastPointY = 0.0;
  private long lastPointIndex = -1;

  private Section dataLastLastSection = null;
  private Section dataLastSection = null;
  private Section nowSection = null;

  private final ArrayDeque<Section> dataSectionQueue = new ArrayDeque<>();
  private ArrayDeque<MatchState> stateQueue = new ArrayDeque<>();
  private ArrayDeque<MatchState> nextStateQueue = new ArrayDeque<>();
  private RegexMatchState regexMatchState = null;

  private int matchResultID = 0;

  private double gap = 0;
  int dataSectionIndex = 0;

  private MatchState matchResult = null;
  private RegexMatchState regexMatchResult = null;

  private final ArrayDeque<Section> sectionListForDelay = new ArrayDeque<>();

  public QetchAlgorithm() {}

  public QetchAlgorithm(CompiledPattern compiledPattern) {
    this.compiledPattern = compiledPattern;
  }

  public static void validatePattern(String pattern) {
    parseAndValidatePattern(pattern);
  }

  public static CompiledPattern compilePattern(
      String pattern, boolean isPatternFromOrigin, double smoothValue) {
    List<String> patternPieces = parseAndValidatePattern(pattern);
    boolean isRegex = false;
    List<PatternSegment> patternSegments = new ArrayList<>();
    PatternSegment patternSegment = null;

    int numIndex = -1;
    int pointIndex = -1;
    for (String piece : patternPieces) {
      if (piece.equals("{") || piece.equals("}*") || piece.equals("}+")) {
        isRegex = true;
        if (patternSegment != null) {
          patternSegments.add(patternSegment);
          numIndex = patternSegments.size() - 1;
        }
        patternSegment = null;
        patternSegments.add(new PatternSegment(piece));
      } else {
        // Every dataSegment ends with the point that also starts the next dataSegment.
        pointIndex++;
        double num = Double.parseDouble(piece);
        Point point = new Point(pointIndex, num);
        if (patternSegment == null) {
          if (numIndex >= 0) {
            patternSegments.get(numIndex).addPoint(new Point(pointIndex, num));
          }
          patternSegment = new PatternSegment();
        }
        patternSegment.addPoint(point);
      }
    }
    if (patternSegment != null && patternSegment.getPoints().size() >= 2) {
      patternSegments.add(patternSegment);
    }

    boolean hasDataSegment = false;
    for (PatternSegment segment : patternSegments) {
      if (!segment.isConstantChar()) {
        hasDataSegment = true;
        break;
      }
    }
    if (!hasDataSegment) {
      throw new IllegalArgumentException(
          String.format(QueryMessages.INVALID_PATTERN_MUST_CONTAIN_DATA_POINTS, pattern));
    }

    for (PatternSegment segment : patternSegments) {
      if (!segment.isConstantChar()) {
        segment.trans2SectionList(isPatternFromOrigin, smoothValue);
      }
    }

    if (isRegex) {
      Deque<PatternSegment> arrayDeque = new ArrayDeque<>();
      for (PatternSegment segment : patternSegments) {
        if (segment.isConstantChar()
            && (segment.getRepeatSign().equals("}*") || segment.getRepeatSign().equals("}+"))) {
          PatternSegment popped = arrayDeque.pop();
          while (!arrayDeque.isEmpty() && !arrayDeque.peek().isConstantChar()) {
            PatternSegment topSegment = arrayDeque.pop();
            popped.concatNear(topSegment);
          }
          arrayDeque.pop(); // pop '{'
          popped.concatHeadAndTail();
          if (segment.getRepeatSign().equals("}*")) {
            popped.setIsZeroRepeat(true);
          }
          arrayDeque.push(popped);
        } else {
          arrayDeque.push(segment);
        }
      }

      PatternSegment combined = arrayDeque.pop();
      while (!arrayDeque.isEmpty()) {
        PatternSegment topSegment = arrayDeque.pop();
        combined.concatNear(topSegment);
      }
      for (Section section : combined.getEndSectionList()) {
        section.setIsFinal(true);
      }

      Section startSection = indexRegexAutomaton(combined.getStartSectionList());
      return new CompiledPattern(true, startSection, null);
    } else {
      PatternSegment onlySegment = patternSegments.get(0);
      List<Section> sections = onlySegment.getSections();
      sections.get(sections.size() - 1).setIsFinal(true);
      Section[] flatSections = sections.toArray(new Section[0]);
      for (int i = 0; i < flatSections.length; i++) {
        flatSections[i].setId(i);
      }
      return new CompiledPattern(false, flatSections[0], flatSections);
    }
  }

  private static List<String> parseAndValidatePattern(String pattern) {
    if (pattern == null) {
      throw new IllegalArgumentException(
          String.format(QueryMessages.INVALID_PATTERN_MUST_CONTAIN_DATA_POINTS, pattern));
    }

    String[] patternPiecesTemp = pattern.split(",");
    List<String> patternPieces = new ArrayList<>();
    for (String piece : patternPiecesTemp) {
      for (int j = 0; j < piece.length(); j++) {
        char c = piece.charAt(j);
        if (c == '{') {
          patternPieces.add("{");
        } else if (c == '}') {
          if (j + 1 < piece.length() && piece.charAt(j + 1) == '*') {
            patternPieces.add("}*");
            j++;
          } else if (j + 1 < piece.length() && piece.charAt(j + 1) == '+') {
            patternPieces.add("}+");
            j++;
          } else {
            throw new IllegalArgumentException(
                String.format(QueryMessages.INVALID_PATTERN_MISSING_REPEAT_SIGN, pattern));
          }
        } else if (c == '+' || c == '*') {
          // Valid repetition signs are consumed together with the preceding '}'.
          throw new IllegalArgumentException(
              String.format(
                  QueryMessages
                      .EXCEPTION_INVALID_PATTERN_ARG_REPETITION_SIGNS_AND_MUST_IMMEDIATELY_FOLLOW_30FC3998,
                  pattern));
        } else if (Character.isDigit(c) || c == '.' || c == '-') {
          StringBuilder numBuilder = new StringBuilder();
          while (j < piece.length()
              && (Character.isDigit(piece.charAt(j))
                  || piece.charAt(j) == '.'
                  || piece.charAt(j) == '-')) {
            numBuilder.append(piece.charAt(j));
            j++;
          }
          j--;
          patternPieces.add(numBuilder.toString());
        }
      }
    }

    int pointCount = 0;
    Deque<Integer> groupStarts = new ArrayDeque<>();
    for (String piece : patternPieces) {
      if (piece.equals("{")) {
        groupStarts.push(pointCount);
      } else if (piece.equals("}*") || piece.equals("}+")) {
        if (groupStarts.isEmpty()) {
          throw new IllegalArgumentException(
              String.format(
                  QueryMessages.EXCEPTION_INVALID_PATTERN_ARG_UNMATCHED_OR_9B5E4AE4, pattern));
        }
        if (groupStarts.pop() == pointCount) {
          throw new IllegalArgumentException(
              String.format(
                  QueryMessages
                      .EXCEPTION_INVALID_PATTERN_ARG_REPETITION_GROUPS_MUST_CONTAIN_AT_LEAST_ONE_NUMERIC_DATA_POINT_E1880CCB,
                  pattern));
        }
      } else {
        try {
          Double.parseDouble(piece);
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException(
              String.format(
                  QueryMessages
                      .EXCEPTION_INVALID_PATTERN_ARG_INVALID_NUMERIC_DATA_POINT_ARG_12165323,
                  pattern,
                  piece),
              e);
        }
        pointCount++;
      }
    }
    if (!groupStarts.isEmpty()) {
      throw new IllegalArgumentException(
          String.format(
              QueryMessages.EXCEPTION_INVALID_PATTERN_ARG_UNMATCHED_OR_9B5E4AE4, pattern));
    }
    if (pointCount < 2) {
      throw new IllegalArgumentException(
          String.format(QueryMessages.INVALID_PATTERN_MUST_CONTAIN_DATA_POINTS, pattern));
    }
    return patternPieces;
  }

  private static Section indexRegexAutomaton(List<Section> startSections) {
    int id = 0;
    ArrayDeque<Section> queue = new ArrayDeque<>();
    Section startSection;
    if (startSections.size() >= 2) {
      // Use sign = 2 to mark a virtual start section fanning out to multiple start sections.
      Section virtualStartSection = new Section(2, 0);
      for (Section section : startSections) {
        virtualStartSection.addNextSectionUnique(section, false);
      }
      queue.addLast(virtualStartSection);
      startSection = virtualStartSection;
    } else {
      queue.addLast(startSections.get(0));
      startSection = startSections.get(0);
    }

    while (!queue.isEmpty()) {
      Section section = queue.pollFirst();
      if (section.isVisited()) {
        continue;
      }
      section.setId(id++);
      section.setIsVisited(true);
      for (Section nextSection : section.getNextSectionList()) {
        if (!nextSection.isVisited()) {
          queue.addLast(nextSection);
        }
      }
    }
    return startSection;
  }

  public void parsePattern2Automaton(String pattern) {
    this.compiledPattern = compilePattern(pattern, isPatternFromOrigin, smoothValue);
  }

  // Only used after a closed data segment has been fully flushed.
  public void environmentClear() {
    this.dataLastLastSection = null;
    this.dataLastSection = null;
    this.nowSection = null;

    this.dataSectionQueue.clear();
    this.stateQueue.clear();
    this.nextStateQueue.clear();
    this.regexMatchState = null;

    this.gap = 0;
    this.dataSectionIndex = 0;
  }

  public void matchResultClear() {
    this.matchResult = null;
    this.regexMatchResult = null;
  }

  public boolean hasMatchResult() {
    return this.matchResult != null;
  }

  public MatchState getMatchResult() {
    return this.matchResult;
  }

  public boolean hasRegexMatchResult() {
    return compiledPattern != null && compiledPattern.isRegex && this.regexMatchResult != null;
  }

  public RegexMatchState getRegexMatchResult() {
    return this.regexMatchResult;
  }

  /**
   * Returns the lowest 0-based input row index that may still be emitted by future matches in the
   * current partition.
   */
  public long getMinRetainedPointIndex() {
    long minIdx = hasLastPoint ? lastPointIndex : pointNum + 1;
    if (matchResult != null && !matchResult.getDataSectionList().isEmpty()) {
      Section first = matchResult.getDataSectionList().get(0);
      if (first.getPointCount() > 0) {
        minIdx = Math.min(minIdx, first.getFirstPointIndex());
      }
    }
    if (regexMatchResult != null && !regexMatchResult.getDataSectionList().isEmpty()) {
      Section first = regexMatchResult.getDataSectionList().get(0);
      if (first.getPointCount() > 0) {
        minIdx = Math.min(minIdx, first.getFirstPointIndex());
      }
    }
    if (isNewDataSegment) {
      return minIdx;
    }
    Section head = dataSectionQueue.peekFirst();
    if (head != null && head.getPointCount() > 0) {
      minIdx = Math.min(minIdx, head.getFirstPointIndex());
    }
    if (regexMatchState != null && !regexMatchState.getDataSectionList().isEmpty()) {
      Section first = regexMatchState.getDataSectionList().get(0);
      if (first.getPointCount() > 0) {
        minIdx = Math.min(minIdx, first.getFirstPointIndex());
      }
    }
    Section delayHead = sectionListForDelay.peekFirst();
    if (delayHead != null && delayHead.getPointCount() > 0) {
      minIdx = Math.min(minIdx, delayHead.getFirstPointIndex());
    }
    if (dataLastLastSection != null && dataLastLastSection.getPointCount() > 0) {
      minIdx = Math.min(minIdx, dataLastLastSection.getFirstPointIndex());
    }
    if (dataLastSection != null && dataLastSection.getPointCount() > 0) {
      minIdx = Math.min(minIdx, dataLastSection.getFirstPointIndex());
    }
    if (nowSection != null && nowSection.getPointCount() > 0) {
      minIdx = Math.min(minIdx, nowSection.getFirstPointIndex());
    }
    return minIdx;
  }

  // Used in constant automaton: read-only scan over dataSectionQueue so overlapping states keep
  // their sections intact; obsolete sections are reclaimed afterward by addSectionInConstant.
  private void calcMatchValue(MatchState matchState) {
    Section[] patternSections = compiledPattern.constantSections;
    matchState.prepareForScoring(patternSections.length);
    matchState.calcGlobalRatio(
        compiledPattern.constantPatternHeight, compiledPattern.constantPatternWidth, smoothValue);
    int startId = matchState.getStartSectionId();
    int patternIdx = 0;
    for (Section section : dataSectionQueue) {
      if (section.getId() < startId) {
        continue;
      }
      if (matchState.calcOneSectionMatchValue(
          patternSections[patternIdx], section, smoothValue, threshold)) {
        break;
      }
      patternIdx++;
      if (patternIdx >= patternSections.length) {
        break;
      }
    }
    if (matchState.isFinish()) {
      matchResult = matchState;
    }
  }

  private boolean checkBoundLimit(MatchState state) {
    return (state.getDataHeightBound() <= this.heightLimit)
        && (state.getDataWidthBound() <= this.widthLimit);
  }

  private void addSectionInConstant(Section section) {
    section.setId(dataSectionIndex++);
    dataSectionQueue.addLast(section);

    Section[] patternSections = compiledPattern.constantSections;
    int patternLen = patternSections.length;

    nextStateQueue.clear();
    while (!stateQueue.isEmpty()) {
      MatchState state = stateQueue.pollFirst();
      int pIdx = state.getPatternIndex();
      Section expectedPattern = patternSections[pIdx];
      if (state.checkSign(section, expectedPattern) && checkBoundLimit(state)) {
        if (pIdx == patternLen - 1) {
          calcMatchValue(state);
        } else {
          state.advancePatternIndex();
          nextStateQueue.addLast(state);
        }
      }
    }

    // Start a new candidate only when this section's sign matches the pattern's starting sign.
    if (compiledPattern.matchesStartSign(section.getSign())) {
      int initMismatch = (section.getSign() == patternSections[0].getSign()) ? 0 : 1;
      MatchState fresh = new MatchState(section, initMismatch);
      if (checkBoundLimit(fresh)) {
        if (patternLen == 1) {
          calcMatchValue(fresh);
        } else {
          fresh.advancePatternIndex();
          nextStateQueue.addLast(fresh);
        }
      }
    }

    ArrayDeque<MatchState> tmp = stateQueue;
    stateQueue = nextStateQueue;
    nextStateQueue = tmp;

    int lastToThrowIndex =
        stateQueue.isEmpty() ? dataSectionIndex : stateQueue.peekFirst().getStartSectionId();

    while (!dataSectionQueue.isEmpty() && dataSectionQueue.peekFirst().getId() < lastToThrowIndex) {
      dataSectionQueue.pollFirst();
    }
  }

  private void addSectionInRegex(Section section) {
    section.setId(dataSectionIndex++);

    if (regexMatchState == null && dataSectionQueue.isEmpty()) {
      if (!compiledPattern.matchesStartSign(section.getSign())) {
        return;
      }
      dataSectionQueue.addLast(section);
      regexMatchState = new RegexMatchState(compiledPattern.startSection);
    } else {
      dataSectionQueue.addLast(section);
      if (regexMatchState == null) {
        regexMatchState = new RegexMatchState(compiledPattern.startSection);
      }
    }

    if (regexMatchState.addSection(section, heightLimit, widthLimit, smoothValue, threshold)) {
      dataSectionQueue.pollFirst();
      if (!regexMatchState.getMatchResult().isEmpty()) {
        regexMatchResult = regexMatchState;
        regexMatchState = null;
        return;
      }
      regexMatchState = null;
      drainRegexQueueForNextMatch();
    }
  }

  /**
   * Replays buffered sections in {@code dataSectionQueue} from subsequent starting positions until
   * either a match is produced, the queue is exhausted, or a live {@code regexMatchState} needs
   * more sections.
   *
   * @return {@code true} if {@code regexMatchResult} was populated with a match.
   */
  private boolean drainRegexQueueForNextMatch() {
    int replayOps = 0;
    boolean isNext = true;
    while (!dataSectionQueue.isEmpty() && isNext) {
      while (!dataSectionQueue.isEmpty()
          && !compiledPattern.matchesStartSign(dataSectionQueue.peekFirst().getSign())) {
        dataSectionQueue.pollFirst();
      }
      if (dataSectionQueue.isEmpty()) {
        break;
      }
      isNext = false;
      regexMatchState = new RegexMatchState(compiledPattern.startSection);
      for (Section dataSection : dataSectionQueue) {
        if ((++replayOps & 1023) == 0 && Thread.currentThread().isInterrupted()) {
          throw new UDFException(
              QueryMessages.EXCEPTION_PATTERN_MATCH_EXECUTION_WAS_INTERRUPTED_F2C6068F);
        }
        if (regexMatchState.addSection(
            dataSection, heightLimit, widthLimit, smoothValue, threshold)) {
          dataSectionQueue.pollFirst();
          if (!regexMatchState.getMatchResult().isEmpty()) {
            regexMatchResult = regexMatchState;
            regexMatchState = null;
            return true;
          }
          regexMatchState = null;
          isNext = true;
          break;
        }
      }
    }
    return false;
  }

  public boolean checkNextMatchResult() {
    while (!sectionListForDelay.isEmpty()) {
      Section section = sectionListForDelay.pollFirst();
      addSectionInConstant(section);
      if (hasMatchResult()) {
        return true;
      }
    }
    return false;
  }

  public boolean checkNextRegexMatchResult() {
    if (drainRegexQueueForNextMatch()) {
      return true;
    }
    while (!sectionListForDelay.isEmpty()) {
      Section section = sectionListForDelay.pollFirst();
      addSectionInRegex(section);
      if (hasRegexMatchResult()) {
        return true;
      }
    }
    return false;
  }

  private void addSection(Section section) {
    if (hasMatchResult() || hasRegexMatchResult()) {
      sectionListForDelay.addLast(section);
    } else {
      if (compiledPattern.isRegex) {
        addSectionInRegex(section);
      } else {
        addSectionInConstant(section);
      }
    }
  }

  private void closeNowSection() {
    if (nowSection.getHeightBound() <= smoothValue) {
      nowSection.setSign(0);
    }

    if (dataLastSection == null) {
      dataLastSection = nowSection;
    } else {
      if (dataLastSection.getSign() != 0) {
        if (dataLastLastSection != null) {
          addSection(dataLastLastSection);
        }
        dataLastLastSection = dataLastSection;
        dataLastSection = nowSection;
      } else {
        if (nowSection.getSign() == 0) {
          // Fast path: combined height still within smoothValue -> merge in place with zero list
          // allocation.
          if (dataLastSection.canConcatFlat(nowSection, smoothValue)) {
            dataLastSection.combine(nowSection);
            return;
          }
          List<Section> concatResult = dataLastSection.concat(nowSection, smoothValue);
          if (concatResult.size() == 3) {
            if (dataLastLastSection == null) {
              addSection(concatResult.get(0));
              dataLastLastSection = concatResult.get(1);
              dataLastSection = concatResult.get(2);
            } else {
              if (concatResult.get(0).getPointCount() <= LINE_SECTION_TOLERANCE) {
                if (dataLastLastSection.getSign() == concatResult.get(1).getSign()) {
                  dataLastLastSection.combine(concatResult.get(0));
                  dataLastLastSection.combine(concatResult.get(1));
                  dataLastSection = concatResult.get(2);
                } else {
                  dataLastLastSection.combine(concatResult.get(0));
                  addSection(dataLastLastSection);
                  dataLastLastSection = concatResult.get(1);
                  dataLastSection = concatResult.get(2);
                }
              } else {
                addSection(dataLastLastSection);
                addSection(concatResult.get(0));
                dataLastLastSection = concatResult.get(1);
                dataLastSection = concatResult.get(2);
              }
            }
          } else if (concatResult.size() == 2) {
            if (dataLastLastSection == null) {
              dataLastLastSection = concatResult.get(0);
              dataLastSection = concatResult.get(1);
            } else {
              if (concatResult.get(0).getSign() == 0) {
                if (concatResult.get(0).getPointCount() <= LINE_SECTION_TOLERANCE) {
                  if (dataLastLastSection.getSign() == concatResult.get(1).getSign()) {
                    dataLastLastSection.combine(concatResult.get(0));
                    dataLastLastSection.combine(concatResult.get(1));
                    dataLastSection = null;
                  } else {
                    dataLastLastSection.combine(concatResult.get(0));
                    dataLastSection = concatResult.get(1);
                  }
                } else {
                  addSection(dataLastLastSection);
                  dataLastLastSection = concatResult.get(0);
                  dataLastSection = concatResult.get(1);
                }
              } else {
                if (dataLastLastSection.getSign() == concatResult.get(0).getSign()) {
                  dataLastLastSection.combine(concatResult.get(0));
                } else {
                  addSection(dataLastLastSection);
                  dataLastLastSection = concatResult.get(0);
                }
                dataLastSection = concatResult.get(1);
              }
            }
          } else {
            dataLastSection = concatResult.get(0);
          }
        } else {
          if (dataLastLastSection == null) {
            dataLastLastSection = dataLastSection;
            dataLastSection = nowSection;
          } else {
            if (dataLastSection.getPointCount() <= LINE_SECTION_TOLERANCE) {
              if (dataLastLastSection.getSign() == nowSection.getSign()) {
                dataLastLastSection.combine(dataLastSection);
                dataLastLastSection.combine(nowSection);
                dataLastSection = null;
              } else {
                dataLastLastSection.combine(dataLastSection);
                dataLastSection = nowSection;
              }
            } else {
              addSection(dataLastLastSection);
              dataLastLastSection = dataLastSection;
              dataLastSection = nowSection;
            }
          }
        }
      }
    }
  }

  public void closeNowDataSegment() {
    if (isNewDataSegment || nowSection == null) {
      // Already closed (e.g., on a gap at the final point) or fewer than two points in segment.
      isNewDataSegment = true;
      return;
    }
    closeNowSection();
    if (dataLastLastSection != null && dataLastSection != null) {
      if (dataLastSection.getSign() == 0
          && dataLastSection.getPointCount() <= LINE_SECTION_TOLERANCE) {
        dataLastLastSection.combine(dataLastSection);
        dataLastLastSection.setIsFinal(true);
        addSection(dataLastLastSection);
      } else {
        addSection(dataLastLastSection);
        dataLastSection.setIsFinal(true);
        addSection(dataLastSection);
      }
    } else {
      if (dataLastLastSection != null) {
        dataLastLastSection.setIsFinal(true);
        addSection(dataLastLastSection);
      }
      if (dataLastSection != null) {
        dataLastSection.setIsFinal(true);
        addSection(dataLastSection);
      }
    }
    isNewDataSegment = true;
  }

  public void addPoint(Point point) {
    addPoint(point.x, point.y, point.index);
  }

  public void addPoint(double x, double y, long index) {
    if (isNewDataSegment) {
      environmentClear();
      isNewDataSegment = false;
    }
    if (hasLastPoint) {
      double dx = Math.abs(x - lastPointX);
      if (this.gap <= 0) {
        this.gap = dx;
      } else if (dx > GAP_TOLERANCE * this.gap) {
        lastPointX = x;
        lastPointY = y;
        lastPointIndex = index;
        closeNowDataSegment();
        return;
      }

      double slope = tangent(lastPointX, lastPointY, x, y);
      double sign = Math.signum(slope);
      if (nowSection == null) {
        nowSection = new Section(sign);
        nowSection.addPoint(lastPointX, lastPointY, lastPointIndex);
      } else if (sign != nowSection.getSign()) {
        closeNowSection();
        nowSection = new Section(sign);
        nowSection.addPoint(lastPointX, lastPointY, lastPointIndex);
      }
      nowSection.addPoint(x, y, index);
    }
    hasLastPoint = true;
    lastPointX = x;
    lastPointY = y;
    lastPointIndex = index;
  }

  // variables getter and setter
  public void setThreshold(double threshold) {
    this.threshold = threshold;
  }

  public void setSmoothValue(double smoothValue) {
    this.smoothValue = smoothValue;
  }

  public void setWidthLimit(double widthLimit) {
    this.widthLimit = widthLimit;
  }

  public void setHeightLimit(double heightLimit) {
    this.heightLimit = heightLimit;
  }

  public void setIsPatternFromOrigin(boolean isPatternFromOrigin) {
    this.isPatternFromOrigin = isPatternFromOrigin;
  }

  public long nextPointIndex() {
    pointNum++;
    return pointNum;
  }

  public int getMatchResultID() {
    return matchResultID++;
  }
}
