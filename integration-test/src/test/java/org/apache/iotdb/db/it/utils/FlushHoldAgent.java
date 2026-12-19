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

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.ProtectionDomain;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Launch-time instrumentation for IT child DataNodes that deterministically holds the first {@code
 * MemTableFlushTask#syncFlushMemTable()} call of an armed DataRegion on a bounded test-controlled
 * latch. No production classes are modified on disk, and the gate runs at entry of {@code
 * syncFlushMemTable()} before any flush or TsFileProcessor lock is acquired.
 */
public final class FlushHoldAgent {

  private static final String TARGET_CLASS =
      "org/apache/iotdb/db/storageengine/dataregion/flush/MemTableFlushTask";
  private static final String TARGET_METHOD = "syncFlushMemTable";
  private static final String TARGET_DESCRIPTOR = "()V";
  private static final String FLUSH_MANAGER_CLASS =
      "org.apache.iotdb.db.storageengine.dataregion.flush.FlushManager";
  private static final long HOLD_TIMEOUT_MS = 120_000L;

  private static final Map<String, Gate> GATES = new ConcurrentHashMap<>();

  private FlushHoldAgent() {}

  public static void premain(String directory, Instrumentation instrumentation) throws IOException {
    instrumentation.addTransformer(new Transformer());
    ServerSocket server = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());
    Thread controller = new Thread(() -> serve(server), "flush-hold-it-controller");
    controller.setDaemon(true);
    controller.start();
    long pid = ProcessHandle.current().pid();
    Path tmp = Paths.get(directory, pid + ".port.tmp");
    Path endpoint = Paths.get(directory, pid + ".port");
    Files.write(
        tmp,
        Collections.singletonList(Integer.toString(server.getLocalPort())),
        StandardCharsets.UTF_8);
    try {
      Files.move(
          tmp, endpoint, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (AtomicMoveNotSupportedException e) {
      Files.move(tmp, endpoint, StandardCopyOption.REPLACE_EXISTING);
    }
  }

  private static void serve(ServerSocket server) {
    while (!server.isClosed()) {
      try (Socket socket = server.accept();
          DataInputStream input = new DataInputStream(socket.getInputStream());
          DataOutputStream output = new DataOutputStream(socket.getOutputStream())) {
        socket.setSoTimeout(5_000);
        Map<String, String> response;
        try {
          String command = input.readUTF();
          String storageGroup = input.readUTF();
          response = handleCommand(command, storageGroup);
        } catch (Throwable e) {
          response = Collections.singletonMap("error", e.toString());
        }
        output.writeInt(response.size());
        for (Map.Entry<String, String> entry : response.entrySet()) {
          output.writeUTF(entry.getKey());
          output.writeUTF(entry.getValue());
        }
        output.flush();
      } catch (IOException e) {
        // A failed control connection must not disable subsequent release/cleanup requests.
        System.err.println("Flush hold IT control connection failed: " + e);
      }
    }
  }

  private static Map<String, String> handleCommand(String command, String storageGroup)
      throws Exception {
    switch (command) {
      case "arm":
        Gate existing = GATES.putIfAbsent(storageGroup, new Gate());
        if (existing != null) {
          throw new IllegalStateException("Flush gate already armed for " + storageGroup);
        }
        return Collections.emptyMap();
      case "status":
        return buildStatus(storageGroup);
      case "release":
        Gate toRelease = GATES.remove(storageGroup);
        if (toRelease != null) {
          toRelease.release();
        }
        return Collections.emptyMap();
      case "reset":
        for (Gate gate : GATES.values()) {
          gate.release();
        }
        GATES.clear();
        return Collections.emptyMap();
      default:
        throw new IllegalArgumentException("Unknown command: " + command);
    }
  }

  private static Map<String, String> buildStatus(String storageGroup) throws Exception {
    Map<String, String> result = new HashMap<>();
    Gate gate = GATES.get(storageGroup);
    result.put("armed", Boolean.toString(gate != null));
    result.put("held", Boolean.toString(gate != null && gate.held.get()));
    result.put("timedOut", Boolean.toString(gate != null && gate.timedOut.get()));
    result.put("interrupted", Boolean.toString(gate != null && gate.interrupted.get()));
    Object flushManager = Class.forName(FLUSH_MANAGER_CLASS).getMethod("getInstance").invoke(null);
    Object working =
        flushManager.getClass().getMethod("getNumberOfWorkingTasks").invoke(flushManager);
    Object waiting =
        flushManager.getClass().getMethod("getNumberOfWaitingTasks").invoke(flushManager);
    result.put("workingTasks", working.toString());
    result.put("waitingTasks", waiting.toString());
    return result;
  }

  /**
   * Invoked by bytecode injected at entry of {@code MemTableFlushTask#syncFlushMemTable()}. Never
   * throws so that a test control timeout or interrupt cannot trip DataNode unrecoverable-error
   * handling.
   */
  public static void beforeSyncFlush(Object flushTask) {
    String storageGroup = readStorageGroup(flushTask);
    if (storageGroup == null) {
      return;
    }
    Gate gate = GATES.get(storageGroup);
    if (gate == null || !gate.claimHold()) {
      return;
    }
    gate.awaitRelease();
  }

  private static String readStorageGroup(Object flushTask) {
    if (flushTask == null) {
      return null;
    }
    try {
      Field field = flushTask.getClass().getDeclaredField("storageGroup");
      field.setAccessible(true);
      Object value = field.get(flushTask);
      return value == null ? null : value.toString();
    } catch (ReflectiveOperationException e) {
      return null;
    }
  }

  private static final class Gate {
    private final AtomicBoolean claimed = new AtomicBoolean(false);
    private final AtomicBoolean held = new AtomicBoolean(false);
    private final AtomicBoolean timedOut = new AtomicBoolean(false);
    private final AtomicBoolean interrupted = new AtomicBoolean(false);
    private final CountDownLatch releaseLatch = new CountDownLatch(1);

    private boolean claimHold() {
      return claimed.compareAndSet(false, true);
    }

    private void release() {
      releaseLatch.countDown();
    }

    private void awaitRelease() {
      held.set(true);
      try {
        if (!releaseLatch.await(HOLD_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
          timedOut.set(true);
        }
      } catch (InterruptedException e) {
        interrupted.set(true);
        Thread.currentThread().interrupt();
      } finally {
        held.set(false);
      }
    }
  }

  private static final class Transformer implements ClassFileTransformer {
    @Override
    public byte[] transform(
        ClassLoader loader,
        String className,
        Class<?> classBeingRedefined,
        ProtectionDomain protectionDomain,
        byte[] classfileBuffer) {
      if (!TARGET_CLASS.equals(className)) {
        return null;
      }
      ClassReader reader = new ClassReader(classfileBuffer);
      ClassWriter writer = new ClassWriter(reader, ClassWriter.COMPUTE_MAXS);
      reader.accept(new HookClassVisitor(writer), 0);
      return writer.toByteArray();
    }
  }

  private static final class HookClassVisitor extends ClassVisitor {
    private HookClassVisitor(ClassVisitor visitor) {
      super(Opcodes.ASM9, visitor);
    }

    @Override
    public MethodVisitor visitMethod(
        int access, String name, String descriptor, String signature, String[] exceptions) {
      MethodVisitor visitor = super.visitMethod(access, name, descriptor, signature, exceptions);
      if (!TARGET_METHOD.equals(name) || !TARGET_DESCRIPTOR.equals(descriptor)) {
        return visitor;
      }
      return new HookMethodVisitor(visitor);
    }
  }

  private static final class HookMethodVisitor extends MethodVisitor {
    private HookMethodVisitor(MethodVisitor visitor) {
      super(Opcodes.ASM9, visitor);
    }

    @Override
    public void visitCode() {
      super.visitCode();
      super.visitVarInsn(Opcodes.ALOAD, 0);
      super.visitMethodInsn(
          Opcodes.INVOKESTATIC,
          Type.getInternalName(FlushHoldAgent.class),
          "beforeSyncFlush",
          "(Ljava/lang/Object;)V",
          false);
    }
  }
}
