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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.it.pipe;

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

@RunWith(IoTDBTestRunner.class)
@Category({
  LocalStandaloneIT.class,
  ClusterIT.class,
  TableLocalStandaloneIT.class,
  TableClusterIT.class
})
public class IoTDBPipePluginManagementIT {

  private static final String PLUGIN_NAME = "SHOW_CREATE_PIPE_PLUGIN_IT";
  private static final String PLUGIN_CLASS_NAME =
      "org.apache.iotdb.it.pipe.ShowCreatePipeProcessor";
  private static final String PLUGIN_JAR_NAME = PLUGIN_NAME + ".jar";
  private static final String DIFFERENT_JAR_PLUGIN_NAME = "SHOW_CREATE_PIPE_PLUGIN_REPLAY_IT";
  private static final String DIFFERENT_JAR_NAME = "different-pipe-processor.jar";
  private static final String REMOTE_URI_PLUGIN_NAME = "SHOW_CREATE_PIPE_PLUGIN_REMOTE_IT";
  private static final String REMOTE_URI_JAR_NAME = "remote-pipe-processor.jar";

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testShowCreatePipePluginWithoutURI() throws Exception {
    final Path pluginJar = buildPluginJar(PLUGIN_JAR_NAME);
    final String showSQL = "SHOW CREATE PIPEPLUGIN " + PLUGIN_NAME.toLowerCase(Locale.ROOT);

    try (Connection treeConnection = EnvFactory.getEnv().getConnection();
        Statement treeStatement = treeConnection.createStatement();
        Connection tableConnection = EnvFactory.getEnv().getTableConnection();
        Statement tableStatement = tableConnection.createStatement()) {
      try {
        treeStatement.execute(
            String.format(
                "CREATE PIPEPLUGIN %s AS '%s' USING URI '%s'",
                PLUGIN_NAME, PLUGIN_CLASS_NAME, pluginJar.toUri()));
        final String treeCreateSQL = assertShowCreate(treeStatement, showSQL, "`");
        final String tableCreateSQL = assertShowCreate(tableStatement, showSQL, "\"");

        treeStatement.execute("DROP PIPEPLUGIN " + PLUGIN_NAME);
        final SQLException missingJar =
            assertThrows(SQLException.class, () -> treeStatement.execute(treeCreateSQL));
        assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), missingJar.getErrorCode());
        assertTrue(missingJar.getMessage(), missingJar.getMessage().contains(PLUGIN_JAR_NAME));

        installPluginJar(pluginJar);
        treeStatement.execute(treeCreateSQL);
        treeStatement.execute("DROP PIPEPLUGIN " + PLUGIN_NAME);
        tableStatement.execute(tableCreateSQL);
        assertShowCreate(tableStatement, showSQL, "\"");
      } finally {
        treeStatement.execute("DROP PIPEPLUGIN IF EXISTS " + PLUGIN_NAME);
      }
    }
  }

  @Test
  public void testShowCreatePipePluginReplayWithDifferentJarFileName() throws Exception {
    final Path pluginJar = buildPluginJar(DIFFERENT_JAR_NAME);
    final String showSQL =
        "SHOW CREATE PIPEPLUGIN " + DIFFERENT_JAR_PLUGIN_NAME.toLowerCase(Locale.ROOT);
    installPluginJarUnderInstallDir(pluginJar, DIFFERENT_JAR_PLUGIN_NAME);

    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            String.format(
                "CREATE PIPEPLUGIN %s AS '%s'", DIFFERENT_JAR_PLUGIN_NAME, PLUGIN_CLASS_NAME));
        final String createSQL =
            assertShowCreate(statement, showSQL, "`", DIFFERENT_JAR_PLUGIN_NAME);

        statement.execute("DROP PIPEPLUGIN " + DIFFERENT_JAR_PLUGIN_NAME);
        statement.execute(createSQL);
        assertShowCreate(statement, showSQL, "`", DIFFERENT_JAR_PLUGIN_NAME);
      } finally {
        statement.execute("DROP PIPEPLUGIN IF EXISTS " + DIFFERENT_JAR_PLUGIN_NAME);
      }
    }
  }

  @Test
  public void testShowCreatePipePluginPreservesRemoteURI() throws Exception {
    final Path pluginJar = buildPluginJar(REMOTE_URI_JAR_NAME);

    try (RemoteJarServer remoteJarServer = new RemoteJarServer(pluginJar);
        Connection treeConnection = EnvFactory.getEnv().getConnection();
        Statement treeStatement = treeConnection.createStatement();
        Connection tableConnection = EnvFactory.getEnv().getTableConnection();
        Statement tableStatement = tableConnection.createStatement()) {
      final String remoteUri = remoteJarServer.getUri();
      try {
        treeStatement.execute("SET CONFIGURATION \"trusted_uri_pattern\"='.*'");
        treeStatement.execute(
            String.format(
                "CREATE PIPEPLUGIN %s AS '%s' USING URI '%s'",
                REMOTE_URI_PLUGIN_NAME, PLUGIN_CLASS_NAME, remoteUri));

        final String treeCreateSQL =
            assertShowCreate(
                treeStatement,
                "SHOW CREATE PIPEPLUGIN " + REMOTE_URI_PLUGIN_NAME.toLowerCase(Locale.ROOT),
                "`",
                REMOTE_URI_PLUGIN_NAME,
                remoteUri);
        assertShowCreate(
            tableStatement,
            "SHOW CREATE PIPEPLUGIN " + REMOTE_URI_PLUGIN_NAME.toLowerCase(Locale.ROOT),
            "\"",
            REMOTE_URI_PLUGIN_NAME,
            remoteUri);

        treeStatement.execute("DROP PIPEPLUGIN " + REMOTE_URI_PLUGIN_NAME);
        treeStatement.execute(treeCreateSQL);
        assertShowCreate(
            treeStatement,
            "SHOW CREATE PIPEPLUGIN " + REMOTE_URI_PLUGIN_NAME.toLowerCase(Locale.ROOT),
            "`",
            REMOTE_URI_PLUGIN_NAME,
            remoteUri);
      } finally {
        try {
          treeStatement.execute("DROP PIPEPLUGIN IF EXISTS " + REMOTE_URI_PLUGIN_NAME);
        } finally {
          treeStatement.execute("SET CONFIGURATION \"trusted_uri_pattern\"='file:.*'");
        }
      }
    }
  }

  private String assertShowCreate(Statement statement, String sql, String quote)
      throws SQLException {
    return assertShowCreate(statement, sql, quote, PLUGIN_NAME);
  }

  private String assertShowCreate(Statement statement, String sql, String quote, String pluginName)
      throws SQLException {
    return assertShowCreate(statement, sql, quote, pluginName, null);
  }

  private String assertShowCreate(
      Statement statement, String sql, String quote, String pluginName, String uriString)
      throws SQLException {
    try (ResultSet resultSet = statement.executeQuery(sql)) {
      assertEquals(2, resultSet.getMetaData().getColumnCount());
      assertTrue(resultSet.next());
      assertEquals(pluginName, resultSet.getString(1));
      final String createSQL = resultSet.getString(2);
      assertEquals(
          String.format(
              "CREATE PIPEPLUGIN %s%s%s AS '%s'%s",
              quote,
              pluginName,
              quote,
              PLUGIN_CLASS_NAME,
              uriString == null ? "" : " USING URI '" + uriString + "'"),
          createSQL);
      assertFalse(resultSet.next());
      return createSQL;
    }
  }

  private void installPluginJar(Path pluginJar) throws IOException {
    for (final DataNodeWrapper dataNode : EnvFactory.getEnv().getDataNodeWrapperList()) {
      final Path pluginDirectory = Paths.get(dataNode.getNodePath(), "ext", "pipe");
      Files.copy(
          pluginJar, pluginDirectory.resolve(PLUGIN_JAR_NAME), StandardCopyOption.REPLACE_EXISTING);
    }
  }

  private void installPluginJarUnderInstallDir(Path pluginJar, String pluginName)
      throws IOException {
    for (final DataNodeWrapper dataNode : EnvFactory.getEnv().getDataNodeWrapperList()) {
      final Path pluginDirectory =
          Paths.get(dataNode.getNodePath(), "ext", "pipe", "install", pluginName);
      Files.createDirectories(pluginDirectory);
      Files.copy(
          pluginJar,
          pluginDirectory.resolve(pluginJar.getFileName()),
          StandardCopyOption.REPLACE_EXISTING);
    }
  }

  private Path buildPluginJar(String jarFileName) throws Exception {
    final Path sourceRoot = temporaryFolder.newFolder("pipe-plugin-source").toPath();
    final Path sourceDirectory = sourceRoot.resolve("org/apache/iotdb/it/pipe");
    Files.createDirectories(sourceDirectory);
    final Path sourceFile = sourceDirectory.resolve("ShowCreatePipeProcessor.java");
    Files.writeString(
        sourceFile,
        "package org.apache.iotdb.it.pipe;\n"
            + "import org.apache.iotdb.pipe.api.PipeProcessor;\n"
            + "import org.apache.iotdb.pipe.api.annotation.TableModel;\n"
            + "import org.apache.iotdb.pipe.api.annotation.TreeModel;\n"
            + "import org.apache.iotdb.pipe.api.collector.EventCollector;\n"
            + "import org.apache.iotdb.pipe.api.customizer.configuration.PipeProcessorRuntimeConfiguration;\n"
            + "import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;\n"
            + "import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;\n"
            + "import org.apache.iotdb.pipe.api.event.Event;\n"
            + "import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;\n"
            + "@TreeModel @TableModel\n"
            + "public class ShowCreatePipeProcessor implements PipeProcessor {\n"
            + "  public void validate(PipeParameterValidator validator) {}\n"
            + "  public void customize(PipeParameters parameters, PipeProcessorRuntimeConfiguration configuration) {}\n"
            + "  public void process(TabletInsertionEvent event, EventCollector collector) {}\n"
            + "  public void process(Event event, EventCollector collector) {}\n"
            + "  public void close() {}\n"
            + "}\n",
        StandardCharsets.UTF_8);

    final Path classesDirectory = temporaryFolder.newFolder("pipe-plugin-classes").toPath();
    final JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    assertNotNull("The test requires a JDK compiler", compiler);
    final String testClassPath =
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    final ByteArrayOutputStream compilerOutput = new ByteArrayOutputStream();
    final int exitCode =
        compiler.run(
            null,
            compilerOutput,
            compilerOutput,
            "-classpath",
            testClassPath,
            "-d",
            classesDirectory.toString(),
            sourceFile.toString());
    assertEquals(compilerOutput.toString(StandardCharsets.UTF_8), 0, exitCode);

    final Path pluginJar = temporaryFolder.newFile(jarFileName).toPath();
    try (JarOutputStream output = new JarOutputStream(Files.newOutputStream(pluginJar));
        Stream<Path> paths = Files.walk(classesDirectory)) {
      paths
          .filter(Files::isRegularFile)
          .forEach(
              path -> {
                final String entryName =
                    classesDirectory.relativize(path).toString().replace(File.separatorChar, '/');
                try {
                  output.putNextEntry(new JarEntry(entryName));
                  Files.copy(path, output);
                  output.closeEntry();
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
              });
    }
    return pluginJar;
  }

  private static final class RemoteJarServer implements AutoCloseable {
    private final Path pluginJar;
    private final ServerSocket serverSocket;
    private final ExecutorService executor;
    private final String uri;

    private RemoteJarServer(Path pluginJar) throws IOException {
      this.pluginJar = pluginJar;
      serverSocket = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"));
      uri = "http://127.0.0.1:" + serverSocket.getLocalPort() + "/" + pluginJar.getFileName();
      executor = Executors.newSingleThreadExecutor();
      executor.submit(this::serve);
    }

    private String getUri() {
      return uri;
    }

    private void serve() {
      while (!serverSocket.isClosed()) {
        try (Socket socket = serverSocket.accept()) {
          handle(socket);
        } catch (IOException e) {
          if (!serverSocket.isClosed()) {
            throw new RuntimeException(e);
          }
        }
      }
    }

    private void handle(Socket socket) throws IOException {
      final BufferedReader reader =
          new BufferedReader(
              new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
      String line;
      while ((line = reader.readLine()) != null && !line.isEmpty()) {
        // Consume the request headers before writing the response.
      }

      final byte[] content = Files.readAllBytes(pluginJar);
      final OutputStream outputStream = socket.getOutputStream();
      outputStream.write(
          ("HTTP/1.1 200 OK\r\n"
                  + "Content-Length: "
                  + content.length
                  + "\r\n"
                  + "Connection: close\r\n"
                  + "\r\n")
              .getBytes(StandardCharsets.ISO_8859_1));
      outputStream.write(content);
      outputStream.flush();
    }

    @Override
    public void close() throws IOException {
      serverSocket.close();
      executor.shutdownNow();
    }
  }
}
