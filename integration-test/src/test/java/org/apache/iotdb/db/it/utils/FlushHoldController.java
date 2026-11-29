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

package org.apache.iotdb.db.it.utils;

import org.apache.iotdb.it.env.cluster.config.MppJVMConfig;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;

import org.awaitility.Awaitility;
import org.objectweb.asm.ClassReader;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Owns the temporary {@link FlushHoldAgent} jar, child-JVM launch options, and bounded loopback
 * control connections for deterministically holding and releasing blocker flushes in ITs.
 */
public final class FlushHoldController implements AutoCloseable {

  private static final int CONNECT_TIMEOUT_MS = 5_000;
  private static final int READ_TIMEOUT_MS = 5_000;

  private final Path directory;
  private final List<Node> nodes = new ArrayList<>();
  private final MppJVMConfig dataNodeJvmConfig;
  private final List<String> previousJvmOptions;
  private boolean launchEnvironmentRestored;

  public FlushHoldController(MppJVMConfig dataNodeJvmConfig) throws Exception {
    this.dataNodeJvmConfig = dataNodeJvmConfig;
    this.previousJvmOptions = new ArrayList<>(dataNodeJvmConfig.getJvmOptions());
    this.directory = Files.createTempDirectory(Paths.get("target").toAbsolutePath(), "flush-hold-");
    try {
      Path jar = directory.resolve("agent.jar");
      Manifest manifest = new Manifest();
      manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
      manifest.getMainAttributes().putValue("Premain-Class", FlushHoldAgent.class.getName());
      try (JarOutputStream output = new JarOutputStream(Files.newOutputStream(jar), manifest)) {
        addClass(output, FlushHoldAgent.class);
        // Keep ASM inside the temporary agent so child-process classpaths need no test artifacts.
        Path asm =
            Paths.get(
                ClassReader.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        try (JarFile source = new JarFile(asm.toFile())) {
          for (JarEntry entry : source.stream().collect(Collectors.toList())) {
            if (entry.getName().startsWith("org/objectweb/asm/") && !entry.isDirectory()) {
              output.putNextEntry(new JarEntry(entry.getName()));
              try (InputStream input = source.getInputStream(entry)) {
                copy(input, output);
              }
              output.closeEntry();
            }
          }
        }
      }
      List<String> launchOptions = new ArrayList<>(previousJvmOptions);
      launchOptions.add("-javaagent:" + jar + "=" + directory);
      dataNodeJvmConfig.setJvmOptions(launchOptions);
    } catch (Throwable t) {
      try {
        close();
      } catch (IOException suppressed) {
        t.addSuppressed(suppressed);
      }
      throw t;
    }
  }

  /** Restores DataNode JVM options immediately after cluster startup (also on startup failure). */
  public void restoreLaunchEnvironment() {
    if (launchEnvironmentRestored) {
      return;
    }
    dataNodeJvmConfig.setJvmOptions(previousJvmOptions);
    launchEnvironmentRestored = true;
  }

  public Node connect(DataNodeWrapper wrapper) throws Exception {
    long pid = wrapper.getInstance().pid();
    Path endpoint = directory.resolve(pid + ".port");
    Awaitility.await()
        .atMost(30, TimeUnit.SECONDS)
        .until(
            () ->
                Files.isRegularFile(endpoint)
                    && !Files.readAllLines(endpoint, StandardCharsets.UTF_8).isEmpty());
    int port = Integer.parseInt(Files.readAllLines(endpoint, StandardCharsets.UTF_8).get(0).trim());
    Node node = new Node(port);
    nodes.add(node);
    return node;
  }

  /** Releases all armed gates across connected DataNodes. */
  public void reset() throws IOException {
    IOException failure = null;
    for (Node node : nodes) {
      try {
        node.reset();
      } catch (IOException e) {
        if (failure == null) {
          failure = e;
        } else {
          failure.addSuppressed(e);
        }
      }
    }
    if (failure != null) {
      throw failure;
    }
  }

  /**
   * Called after child DataNode processes have stopped so temporary jars can be deleted cleanly.
   */
  @Override
  public void close() throws IOException {
    restoreLaunchEnvironment();
    if (!Files.exists(directory)) {
      return;
    }
    try (Stream<Path> paths = Files.walk(directory)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
        Files.deleteIfExists(path);
      }
    }
  }

  private static void addClass(JarOutputStream output, Class<?> type) throws IOException {
    String name = type.getName().replace('.', '/') + ".class";
    output.putNextEntry(new JarEntry(name));
    try (InputStream input = type.getClassLoader().getResourceAsStream(name)) {
      if (input == null) {
        throw new IOException("Missing agent class: " + name);
      }
      copy(input, output);
    }
    output.closeEntry();
    for (Class<?> nested : type.getDeclaredClasses()) {
      addClass(output, nested);
    }
  }

  private static void copy(InputStream input, JarOutputStream output) throws IOException {
    byte[] buffer = new byte[8_192];
    int length;
    while ((length = input.read(buffer)) != -1) {
      output.write(buffer, 0, length);
    }
  }

  public static final class Status {
    private final boolean armed;
    private final boolean held;
    private final boolean timedOut;
    private final boolean interrupted;
    private final int workingTasks;
    private final int waitingTasks;

    private Status(Map<String, String> values) {
      this.armed = Boolean.parseBoolean(values.get("armed"));
      this.held = Boolean.parseBoolean(values.get("held"));
      this.timedOut = Boolean.parseBoolean(values.get("timedOut"));
      this.interrupted = Boolean.parseBoolean(values.get("interrupted"));
      this.workingTasks = Integer.parseInt(values.get("workingTasks"));
      this.waitingTasks = Integer.parseInt(values.get("waitingTasks"));
    }

    public boolean isArmed() {
      return armed;
    }

    public boolean isHeld() {
      return held;
    }

    public boolean isTimedOut() {
      return timedOut;
    }

    public boolean isInterrupted() {
      return interrupted;
    }

    public int getWorkingTasks() {
      return workingTasks;
    }

    public int getWaitingTasks() {
      return waitingTasks;
    }

    @Override
    public String toString() {
      return "Status{armed="
          + armed
          + ", held="
          + held
          + ", timedOut="
          + timedOut
          + ", interrupted="
          + interrupted
          + ", workingTasks="
          + workingTasks
          + ", waitingTasks="
          + waitingTasks
          + '}';
    }
  }

  public static final class Node {
    private final int port;

    private Node(int port) {
      this.port = port;
    }

    public void arm(String storageGroup) throws IOException {
      request("arm", storageGroup);
    }

    public Status status(String storageGroup) throws IOException {
      return new Status(request("status", storageGroup));
    }

    public void release(String storageGroup) throws IOException {
      request("release", storageGroup);
    }

    public void reset() throws IOException {
      request("reset", "");
    }

    private Map<String, String> request(String command, String storageGroup) throws IOException {
      try (Socket socket = new Socket()) {
        socket.connect(
            new InetSocketAddress(InetAddress.getLoopbackAddress(), port), CONNECT_TIMEOUT_MS);
        socket.setSoTimeout(READ_TIMEOUT_MS);
        try (DataOutputStream output = new DataOutputStream(socket.getOutputStream());
            DataInputStream input = new DataInputStream(socket.getInputStream())) {
          output.writeUTF(command);
          output.writeUTF(storageGroup);
          output.flush();
          Map<String, String> result = new HashMap<>();
          int size = input.readInt();
          for (int i = 0; i < size; i++) {
            result.put(input.readUTF(), input.readUTF());
          }
          if (result.containsKey("error")) {
            throw new IOException("Flush hold IT controller: " + result.get("error"));
          }
          return result;
        }
      }
    }
  }
}
