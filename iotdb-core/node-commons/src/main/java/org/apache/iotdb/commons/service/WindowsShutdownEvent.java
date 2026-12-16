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
package org.apache.iotdb.commons.service;

import org.apache.iotdb.commons.i18n.ServiceMessages;

import com.sun.jna.Native;
import com.sun.jna.platform.win32.Kernel32;
import com.sun.jna.platform.win32.Win32Exception;
import com.sun.jna.platform.win32.WinBase;
import com.sun.jna.platform.win32.WinError;
import com.sun.jna.platform.win32.WinNT;
import org.apache.tsfile.external.commons.lang3.SystemUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** A process-specific shutdown request for Windows JVMs, including console-less javaw processes. */
public final class WindowsShutdownEvent {
  private static final Logger LOGGER = LoggerFactory.getLogger(WindowsShutdownEvent.class);

  // Also used by the Windows stop scripts. The event inherits the node account's default ACL.
  private static final String EVENT_PREFIX = "Global\\ApacheIoTDB-Shutdown-";
  private static boolean listening;

  private WindowsShutdownEvent() {}

  public static synchronized void install() {
    // Edge starts both node roles in the same JVM.
    if (!SystemUtils.IS_OS_WINDOWS || listening) {
      return;
    }
    final String name = EVENT_PREFIX + ProcessHandle.current().pid();
    final WinNT.HANDLE event = Kernel32.INSTANCE.CreateEvent(null, false, false, name);
    final int error = Native.getLastError();
    if (event == null || error == WinError.ERROR_ALREADY_EXISTS) {
      // Never listen on an object created by another process.
      if (event != null) {
        Kernel32.INSTANCE.CloseHandle(event);
      }
      LOGGER.warn(
          ServiceMessages.LOG_CANNOT_LISTEN_FOR_WINDOWS_SHUTDOWN_EVENT_ARG_A8F828EF,
          name,
          new Win32Exception(error));
      return;
    }
    Thread listener = new Thread(() -> awaitShutdown(name, event), "WindowsShutdownEvent");
    listener.setDaemon(true);
    listener.start();
    listening = true;
  }

  private static void awaitShutdown(String name, WinNT.HANDLE event) {
    if (Kernel32.INSTANCE.WaitForSingleObject(event, WinBase.INFINITE) != WinBase.WAIT_OBJECT_0) {
      int error = Native.getLastError();
      Kernel32.INSTANCE.CloseHandle(event);
      LOGGER.warn(
          ServiceMessages.LOG_CANNOT_LISTEN_FOR_WINDOWS_SHUTDOWN_EVENT_ARG_A8F828EF,
          name,
          new Win32Exception(error));
      return;
    }
    // Let Windows close the handle on exit so repeated stop requests work while hooks are running.
    System.exit(0);
  }

  /** Returns whether the process accepted the shutdown request. */
  public static boolean request(long pid) {
    WinNT.HANDLE event =
        Kernel32.INSTANCE.OpenEvent(WinNT.EVENT_MODIFY_STATE, false, EVENT_PREFIX + pid);
    if (event == null) {
      return false;
    }
    try {
      return Kernel32.INSTANCE.SetEvent(event);
    } finally {
      Kernel32.INSTANCE.CloseHandle(event);
    }
  }
}
