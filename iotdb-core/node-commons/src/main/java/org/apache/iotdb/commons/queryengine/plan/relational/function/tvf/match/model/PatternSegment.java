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
import java.util.List;

import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.MatchConfig.LINE_SECTION_TOLERANCE;

public class PatternSegment {
  // variable area
  private final List<Point> points = new ArrayList<>();
  private double totalHeight = 0.0;
  private List<Section> sections = new ArrayList<>();
  private List<Section> startSectionList = new ArrayList<>();
  private List<Section> endSectionList = new ArrayList<>();

  private boolean isConstantChar = false;
  private String repeatSign = null;
  private boolean isZeroRepeat = false; // deal with + repeat
  private boolean isRepeated = false;

  // constant area
  public PatternSegment() {}

  public PatternSegment(String repeatSign) {
    this.isConstantChar = true;
    this.repeatSign = repeatSign;
  }

  // variable get/set area
  public boolean isConstantChar() {
    return isConstantChar;
  }

  public void setIsZeroRepeat(boolean isZeroRepeat) {
    this.isZeroRepeat = isZeroRepeat;
  }

  public String getRepeatSign() {
    return repeatSign;
  }

  public List<Point> getPoints() {
    return points;
  }

  public void addPoint(Point point) {
    this.points.add(point);
    if (point.y > totalHeight) {
      totalHeight = point.y;
    }
  }

  public List<Section> getSections() {
    return this.sections;
  }

  public List<Section> getStartSectionList() {
    return startSectionList;
  }

  public List<Section> getEndSectionList() {
    return endSectionList;
  }

  // special function area
  public static double tangent(Point p1, Point p2) {
    return (p2.y - p1.y) / (p2.x - p1.x);
  }

  public static double tangent(double x1, double y1, double x2, double y2) {
    return (y2 - y1) / (x2 - x1);
  }

  private static void addUnique(List<Section> list, Section section) {
    for (int i = 0; i < list.size(); i++) {
      if (list.get(i) == section) {
        return;
      }
    }
    list.add(section);
  }

  private void closeLastSection(double smoothValue) {
    if (sections.get(sections.size() - 1).getHeightBound() <= smoothValue) {
      sections.get(sections.size() - 1).setSign(0);
    }

    if (sections.size() >= 2 && sections.get(sections.size() - 2).getSign() == 0) {
      if (sections.get(sections.size() - 1).getSign() == 0) {
        List<Section> concatResult =
            sections
                .get(sections.size() - 2)
                .concat(sections.get(sections.size() - 1), smoothValue);

        sections.remove(sections.size() - 1);
        sections.remove(sections.size() - 1);
        if (concatResult.size() == 3) {
          if (!sections.isEmpty()
              && concatResult.get(0).getPointCount() <= LINE_SECTION_TOLERANCE) {
            sections.get(sections.size() - 1).combine(concatResult.get(0));
            if (sections.get(sections.size() - 1).getSign() == concatResult.get(1).getSign()) {
              sections.get(sections.size() - 1).combine(concatResult.get(1));
            } else {
              sections.add(concatResult.get(1));
            }
            sections.add(concatResult.get(2));
          } else {
            sections.add(concatResult.get(0));
            sections.add(concatResult.get(1));
            sections.add(concatResult.get(2));
          }
        } else if (concatResult.size() == 2) {
          if (sections.isEmpty()) {
            sections.add(concatResult.get(0));
            sections.add(concatResult.get(1));
          } else {
            if (concatResult.get(0).getSign() == 0) {
              if (concatResult.get(0).getPointCount() <= LINE_SECTION_TOLERANCE) {
                sections.get(sections.size() - 1).combine(concatResult.get(0));
                if (sections.get(sections.size() - 1).getSign() == concatResult.get(1).getSign()) {
                  sections.get(sections.size() - 1).combine(concatResult.get(1));
                } else {
                  sections.add(concatResult.get(1));
                }
              } else {
                sections.add(concatResult.get(0));
                sections.add(concatResult.get(1));
              }
            } else {
              if (sections.get(sections.size() - 1).getSign() == concatResult.get(0).getSign()) {
                sections.get(sections.size() - 1).combine(concatResult.get(0));
              } else {
                sections.add(concatResult.get(0));
              }
              sections.add(concatResult.get(1));
            }
          }
        } else {
          sections.add(concatResult.get(0));
        }
      } else {
        if (sections.size() >= 3
            && sections.get(sections.size() - 2).getPointCount() <= LINE_SECTION_TOLERANCE) {
          sections.get(sections.size() - 3).combine(sections.get(sections.size() - 2));
          sections.remove(sections.size() - 2);
          if (sections.get(sections.size() - 2).getSign()
              == sections.get(sections.size() - 1).getSign()) {
            sections.get(sections.size() - 2).combine(sections.get(sections.size() - 1));
            sections.remove(sections.size() - 1);
          }
        }
      }
    }
  }

  public void trans2SectionList(boolean isPatternFromOrigin, double smoothValue) {
    // check whether the points.size() >= 2
    if (points.size() < 2) {
      return;
    }

    Point lastPt = null;
    double lastSign = 0;

    // the tangent is calc by the point before the current point, so the first point is not
    // included, and need to add it into the section
    for (int i = 1; i < points.size(); i++) {
      double tangent = tangent(points.get(i - 1), points.get(i));
      Point pt = points.get(i);
      double sign = Math.signum(tangent);

      // only the same sign will be in the same section
      if (sections.isEmpty()) {
        sections.add(new Section(sign));
        sections.get(0).addPoint(points.get(0));
      } else {
        if (sign != lastSign) {
          if (isPatternFromOrigin) {
            closeLastSection(smoothValue);
          }
          sections.add(new Section(sign));
          sections.get(sections.size() - 1).addPoint(lastPt);
        }
      }

      sections.get(sections.size() - 1).addPoint(pt);
      lastPt = pt;
      lastSign = sign;
    }
    if (isPatternFromOrigin) {
      closeLastSection(smoothValue);
    }

    // connect the sections in the same dataSegment
    Section prev = null;
    for (Section s : sections) {
      if (prev != null) {
        prev.addNextSectionUnique(s, false);
        s.addPrevSectionUnique(prev);
      }
      prev = s;
    }

    startSectionList.add(sections.get(0));
    endSectionList.add(sections.get(sections.size() - 1));
  }

  // address the concat of two dataSegment without combine the two dataSegment
  private void concat(PatternSegment patternSegment, boolean isUpdateZeroRepeat) {
    List<Section> newStartSection = new ArrayList<>(patternSegment.getStartSectionList());
    List<Section> newEndSection = new ArrayList<>(endSectionList);

    for (Section lastSection : patternSegment.getEndSectionList()) {
      for (Section firstSection : startSectionList) {
        if (lastSection.getSign() != firstSection.getSign()) {
          lastSection.addNextSectionUnique(firstSection, true);
          firstSection.addPrevSectionUnique(lastSection);
        } else {
          int lastIdx = lastSection.getPointCount() - 1;
          double lastX = lastSection.getX(lastIdx);
          double lastY = lastSection.getY(lastIdx);
          double firstY = firstSection.getY(0);

          // connect the two point at the same x-axis and calc the upHeight
          double upHeight = lastY - firstY;

          Section section = lastSection.copy();

          for (int k = 1; k < firstSection.getPointCount(); k++) {
            section.addPoint(lastX + k, firstSection.getY(k) + upHeight, 0);
          }

          if (!lastSection.getPrevSectionList().isEmpty()) {
            for (Section prevSection : lastSection.getPrevSectionList()) {
              prevSection.addNextSectionUnique(section, true);
              section.addPrevSectionUnique(prevSection);
            }
          } else {
            addUnique(newStartSection, section);
          }

          if (!firstSection.getNextSectionList().isEmpty()) {
            for (Section nextSection : firstSection.getNextSectionList()) {
              section.addNextSectionUnique(nextSection, false);
              nextSection.addPrevSectionUnique(section);
            }
          } else {
            addUnique(newEndSection, section);
          }
          sections.add(section);
        }
      }
    }

    if (isUpdateZeroRepeat) {
      if (patternSegment.isZeroRepeat) {
        for (Section s : startSectionList) {
          addUnique(newStartSection, s);
        }
      }
      if (isZeroRepeat) {
        for (Section s : patternSegment.getEndSectionList()) {
          addUnique(newEndSection, s);
        }
      }
      isZeroRepeat = patternSegment.isZeroRepeat && isZeroRepeat;
    }

    startSectionList = newStartSection;
    endSectionList = newEndSection;
  }

  public void concatNear(PatternSegment patternSegment) {
    concat(patternSegment, true);
    this.isRepeated = false;
    // combine the two sections of dataSegment and this
    patternSegment.getSections().addAll(this.getSections());
    this.sections = patternSegment.getSections();
  }

  public void concatHeadAndTail() {
    if (isRepeated) {
      return;
    }
    concat(this, false);
    this.isRepeated = true;
  }
}
