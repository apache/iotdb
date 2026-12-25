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

package org.apache.iotdb.library.drepair.util;

import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.library.util.RoundingTolerance;
import org.apache.iotdb.library.util.Util;
import org.apache.iotdb.udf.api.access.RowIterator;
import org.apache.iotdb.udf.api.exception.UDFException;

import java.util.PriorityQueue;

public class LsGreedy extends ValueRepair {

  private double center = 0;
  private double sigma;
  private boolean uninformativeSigma;
  private double minCenter = Double.NEGATIVE_INFINITY;
  private double maxCenter = Double.POSITIVE_INFINITY;
  private static final double EPSILON = 1e-12;

  public LsGreedy(RowIterator dataIterator) throws Exception {
    super(dataIterator);
    setParameters();
  }

  private void setParameters() {
    double[] speed = Util.speed(original, time);
    double[] speedchange = Util.variation(speed);
    sigma = Util.mad(speedchange);
    RoundingTolerance tolerance = speedTolerance(Util.variation(time)).differences();
    uninformativeSigma = 3 * sigma <= tolerance.median();
    if (uninformativeSigma) {
      // CENTER can be set after construction. Keep the intersection of compatible
      // intervals so a steady ramp can bypass iterative repair without retaining arrays.
      for (int i = 0; i < speedchange.length; i++) {
        minCenter = Math.max(minCenter, speedchange[i] - tolerance.at(i));
        maxCenter = Math.min(maxCenter, speedchange[i] + tolerance.at(i));
      }
    }
  }

  /** An inferred MAD below the rounding error cannot identify significant changes. */
  public boolean needsSigma() {
    return uninformativeSigma && (center < minCenter || center > maxCenter);
  }

  @Override
  public void repair() {
    repair(0);
  }

  /**
   * Bound iterative refinement for table partitions. Zero preserves the tree-model behavior.
   *
   * @throws UDFException if the specified update limit is reached before convergence
   */
  public void repair(int maxUpdates) {
    int updates = 0;
    repaired = original.clone();
    if (uninformativeSigma && !needsSigma()) {
      return;
    }
    RepairNode[] table = new RepairNode[n];
    PriorityQueue<RepairNode> heap = new PriorityQueue<>();
    for (int i = 1; i < n - 1; i++) {
      RepairNode node = new RepairNode(i);
      table[i] = node;
      if (Math.abs(node.getU() - center) > 3 * sigma) {
        heap.add(node);
      }
    }
    while (true) {
      RepairNode top = heap.peek();
      if (top == null || Math.abs(top.getU() - center) < Math.max(EPSILON, 3 * sigma)) {
        break;
      } // stop greedy algorithm when the heap is empty or all speed changes locate in center±3sigma
      if (maxUpdates > 0 && updates++ >= maxUpdates) {
        throw new UDFException(
            String.format(
                LibraryUdfMessages
                    .EXCEPTION_LSGREEDY_DID_NOT_CONVERGE_WITHIN_ARG_UPDATES_CHECK_CENTER_AND_SIGMA_OR_REDUCE_THE_INPUT_RANGE_EDC9089E,
                maxUpdates));
      }
      top.modify();
      for (int i = Math.max(1, top.getIndex() - 1); i <= Math.min(n - 2, top.getIndex() + 1); i++) {
        heap.remove(table[i]);
        RepairNode temp = new RepairNode(i);
        table[i] = temp;
        if (Math.abs(temp.getU() - center) > 3 * sigma) {
          heap.add(temp);
        }
      }
    }
  }

  class RepairNode implements Comparable<RepairNode> {

    private final int index;
    private final double u; // speed variation

    public RepairNode(int index) {
      this.index = index;
      double v1 = repaired[index + 1] - repaired[index];
      v1 = v1 / (time[index + 1] - time[index]);
      double v2 = repaired[index] - repaired[index - 1];
      v2 = v2 / (time[index] - time[index - 1]);
      this.u = v1 - v2;
    }

    /**
     * modify values of repaired points, to make the difference of its speed variation and center is
     * 1 sigma.
     */
    public void modify() {
      double temp;
      if (sigma < EPSILON) {
        temp = Math.abs(u - center);
      } else {
        temp = Math.max(sigma, Math.abs(u - center) / 3);
      }
      temp *=
          (double) (time[index + 1] - time[index])
              * (time[index] - time[index - 1])
              / (time[index + 1] - time[index - 1]);
      if (this.u > center) {
        repaired[index] += temp;
      } else {
        repaired[index] -= temp;
      }
    }

    @Override
    public int compareTo(RepairNode o) {
      double u1 = Math.abs(this.u - center);
      double u2 = Math.abs(o.u - center);
      if (u1 > u2) {
        return -1;
      } else if (u1 == u2) {
        return 0;
      } else {
        return 1;
      }
    }

    public int getIndex() {
      return index;
    }

    public double getU() {
      return u;
    }
  }

  public void setCenter(double center) {
    this.center = center;
  }

  public void setSigma(double sigma) {
    uninformativeSigma = false;
    this.sigma = sigma;
  }
}
