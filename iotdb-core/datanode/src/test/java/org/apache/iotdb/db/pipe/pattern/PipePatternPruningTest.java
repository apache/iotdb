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

package org.apache.iotdb.db.pipe.pattern;

import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.datastructure.pattern.IoTDBPipePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PipePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixPipePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.UnionIoTDBPipePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.UnionPipePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.WithExclusionIoTDBPipePattern;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;

public class PipePatternPruningTest {

  @Test
  public void testUnionInternalPruning_Cover() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_KEY, "root.db.d1.*,root.db.d1.s1");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue("Should be IoTDBPipePattern", result instanceof IoTDBPipePattern);
    Assert.assertEquals("root.db.d1.*", result.getPattern());
  }

  @Test
  public void testUnionInternalPruning_Duplicates() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_KEY, "root.db.d1,root.db.d1");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof IoTDBPipePattern);
    Assert.assertEquals("root.db.d1", result.getPattern());
  }

  @Test
  public void testInclusionPrunedByExclusion_Partial() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.d1,root.sg.d2");
                put(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY, "root.sg.d1");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof IoTDBPipePattern);
    Assert.assertEquals("root.sg.d2", result.getPattern());
  }

  @Test
  public void testInclusionPrunedByExclusion_FullCoverage_Exception() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.d1");
                put(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY, "root.sg.**");
              }
            });

    try {
      PipePattern.parsePipePatternFromSourceParameters(params);
      Assert.fail("Should throw PipeException because Exclusion fully covers Inclusion");
    } catch (final PipeException ignored) {
      // Expected exception
    }
  }

  @Test
  public void testComplexPruning() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.A,root.sg.B,root.sg.A.sub");
                put(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY, "root.sg.A,root.sg.A.**");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof IoTDBPipePattern);
    Assert.assertEquals("root.sg.B", result.getPattern());
  }

  @Test
  public void testComplexPruning_Prefix() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATTERN_KEY, "root.sg.A,root.sg.B,root.sg.A.sub");
                put(PipeSourceConstant.SOURCE_PATTERN_EXCLUSION_KEY, "root.sg.A");
                put(PipeSourceConstant.SOURCE_PATTERN_FORMAT_KEY, "prefix");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof PrefixPipePattern);
    Assert.assertEquals("root.sg.B", result.getPattern());
  }

  @Test
  public void testUnionPreservedWhenNotCovered() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.d1,root.sg.d2");
                put(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY, "root.other");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof UnionIoTDBPipePattern);
    Assert.assertEquals("root.sg.d1,root.sg.d2", result.getPattern());
  }

  @Test
  public void testPatternAndPatternInclusionPreserved() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATTERN_KEY, "root.sg.A");
                put(PipeSourceConstant.SOURCE_PATTERN_INCLUSION_KEY, "root.sg.B");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof UnionPipePattern);
    Assert.assertEquals("root.sg.A,root.sg.B", result.getPattern());
  }

  @Test
  public void testPathAndPathInclusionPreserved() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.d1");
                put(PipeSourceConstant.SOURCE_PATH_INCLUSION_KEY, "root.sg.d2,root.sg.d3");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof UnionIoTDBPipePattern);
    Assert.assertEquals("root.sg.d1,root.sg.d2,root.sg.d3", result.getPattern());
  }

  @Test
  public void testPathInclusionWithPathExclusionPreserved() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_INCLUSION_KEY, "root.sg.**");
                put(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY, "root.sg.d1,root.sg.d2");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof WithExclusionIoTDBPipePattern);
    Assert.assertEquals(
        "INCLUSION(root.sg.**), EXCLUSION(root.sg.d1,root.sg.d2)", result.getPattern());
  }

  @Test
  public void testPathExclusionWithComplexWildcardPreserved() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(
                    PipeSourceConstant.SOURCE_PATH_KEY,
                    "root.test.g_0.d_2*.**,root.test.g_0.d_20.s_0");
                put(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY, "root.test.g_0.d_20.**");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof WithExclusionIoTDBPipePattern);
    Assert.assertEquals(
        "INCLUSION(root.test.g_0.d_2*.**), EXCLUSION(root.test.g_0.d_20.**)", result.getPattern());
  }

  @Test
  public void testPatternExclusionWithComplexWildcardPreserved() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(
                    PipeSourceConstant.SOURCE_PATTERN_KEY,
                    "root.test.g_0.d_2*.**,root.test.g_0.d_20.s_0");
                put(PipeSourceConstant.SOURCE_PATTERN_EXCLUSION_KEY, "root.test.g_0.d_20.**");
                put(
                    PipeSourceConstant.SOURCE_PATTERN_FORMAT_KEY,
                    PipeSourceConstant.EXTRACTOR_PATTERN_FORMAT_IOTDB_VALUE);
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof WithExclusionIoTDBPipePattern);
    Assert.assertEquals(
        "INCLUSION(root.test.g_0.d_2*.**), EXCLUSION(root.test.g_0.d_20.**)", result.getPattern());
  }

  @Test
  public void testComplexWildcardPathExclusionOverlapsInclusion() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_KEY, "root.db.d1.**");
                put(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY, "root.db.d*.s_0");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof WithExclusionIoTDBPipePattern);
    Assert.assertEquals("INCLUSION(root.db.d1.**), EXCLUSION(root.db.d*.s_0)", result.getPattern());
  }

  @Test
  public void testPartialExclusionDoesNotCoverComplexWildcardInclusion() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_INCLUSION_KEY, "root.db.d*.s_0");
                put(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY, "root.db.d1.s_0");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof WithExclusionIoTDBPipePattern);
    Assert.assertEquals(
        "INCLUSION(root.db.d*.s_0), EXCLUSION(root.db.d1.s_0)", result.getPattern());
  }

  @Test
  public void testMultiLevelWildcardInclusionIsNotCoveredBySingleLevelWildcard() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_INCLUSION_KEY, "root.db.d1.**,root.db.d1.*");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof UnionIoTDBPipePattern);
    Assert.assertEquals("root.db.d1.*,root.db.d1.**", result.getPattern());
  }

  @Test
  public void testMultiLevelWildcardExclusionIsNotCoveredBySingleLevelWildcard() {
    final PipeParameters params =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(PipeSourceConstant.SOURCE_PATH_KEY, "root.db.**");
                put(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY, "root.db.d1.**,root.db.d1.*");
              }
            });

    final PipePattern result = PipePattern.parsePipePatternFromSourceParameters(params);

    Assert.assertTrue(result instanceof WithExclusionIoTDBPipePattern);
    Assert.assertEquals(
        "INCLUSION(root.db.**), EXCLUSION(root.db.d1.*,root.db.d1.**)", result.getPattern());
  }
}
