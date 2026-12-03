#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Summarize failsafe XML reports in a directory."""

import glob
import os
import sys
import xml.etree.ElementTree as ET


def main(report_dir):
    tests = failures = errors = skipped = 0
    failed = []
    slow = []
    for path in glob.glob(os.path.join(report_dir, "TEST-*.xml")):
        try:
            root = ET.parse(path).getroot()
        except ET.ParseError as e:
            print("PARSE ERROR", path, e)
            continue
        t = int(root.get("tests", 0))
        f = int(root.get("failures", 0))
        e = int(root.get("errors", 0))
        s = int(root.get("skipped", 0))
        tests += t
        failures += f
        errors += e
        skipped += s
        slow.append((float(root.get("time", 0)), root.get("name")))
        if f or e:
            for tc in root.iter("testcase"):
                for kind in ("failure", "error"):
                    node = tc.find(kind)
                    if node is not None:
                        msg = (node.get("message") or "").strip().replace("\n", " ")
                        failed.append(
                            (
                                root.get("name"),
                                tc.get("name"),
                                kind,
                                node.get("type", ""),
                                msg[:400],
                            )
                        )
    print("=" * 100)
    print(f"tests={tests} failures={failures} errors={errors} skipped={skipped}")
    print(f"classes={len(slow)}")
    slow.sort(reverse=True)
    print("-- slowest classes --")
    for tm, name in slow[:10]:
        print(f"{tm:9.1f}s  {name}")
    if failed:
        print(f"-- {len(failed)} failed cases --")
        for cls, method, kind, typ, msg in failed:
            print(f"[{kind}] {cls}#{method}")
            print(f"    {typ}: {msg}")
    else:
        print("-- no failures --")


if __name__ == "__main__":
    main(sys.argv[1])
