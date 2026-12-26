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

package org.apache.iotdb.rpc;

import org.apache.iotdb.rpc.i18n.RpcMessages;

import org.apache.thrift.transport.TSSLTransportFactory;
import org.apache.thrift.transport.TServerSocket;
import org.apache.thrift.transport.TSocket;
import org.apache.thrift.transport.TTransportException;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.Enumeration;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Stream;

public final class RpcSslUtils {

  private static final String DEFAULT_PROTOCOL = "TLS";
  private static final Set<String> GENERIC_PROTOCOLS = Set.of("TLS", "SSL", "TLCP");
  private static final String PKCS12_STORE_TYPE = "PKCS12";
  private static final String JKS_STORE_TYPE = "JKS";

  private static final String TLCP_KEY_MANAGER_TYPE = "NewSunX509";
  private static final String TLCP_TRUST_MANAGER_TYPE = "PKIX";

  private static volatile String protocol = DEFAULT_PROTOCOL;

  private RpcSslUtils() {}

  public static void configure(String sslProtocol) {
    protocol = normalizeProtocol(sslProtocol);
  }

  /**
   * Whether the SSLContext algorithm needs an explicit protocol restriction.
   *
   * <p>Generic algorithms retain the provider defaults. TLCPv1.1 contexts already enable only
   * TLCPv1.1; some Kona versions omit it from supported protocols, so a Jetty inclusion filter
   * would disable it.
   */
  public static boolean requiresProtocolRestriction(String sslProtocol) {
    String normalizedProtocol = normalizeProtocol(sslProtocol);
    return !GENERIC_PROTOCOLS.contains(normalizedProtocol.toUpperCase(Locale.ROOT))
        && !"TLCPv1.1".equalsIgnoreCase(normalizedProtocol);
  }

  public static TSSLTransportFactory.TSSLTransportParameters createTSSLTransportParameters() {
    return createTSSLTransportParameters(protocol);
  }

  public static TSSLTransportFactory.TSSLTransportParameters createTSSLTransportParameters(
      String sslProtocol) {
    return new TSSLTransportFactory.TSSLTransportParameters(resolveProtocol(sslProtocol), null);
  }

  public static TServerSocket createServerSocket(
      int port,
      int clientTimeout,
      InetAddress address,
      TSSLTransportFactory.TSSLTransportParameters params)
      throws TTransportException {
    String sslProtocol = protocol;
    TServerSocket serverSocket =
        TSSLTransportFactory.getServerSocket(port, clientTimeout, address, params);
    try {
      if (requiresProtocolRestriction(sslProtocol)) {
        // A version-specific SSLContext does not restrict the server's enabled protocol versions.
        SSLServerSocket sslServerSocket = (SSLServerSocket) serverSocket.getServerSocket();
        String enabledProtocol =
            Stream.of(sslServerSocket.getSupportedProtocols())
                .filter(sslProtocol::equalsIgnoreCase)
                .findFirst()
                .orElse(sslProtocol);
        sslServerSocket.setEnabledProtocols(new String[] {enabledProtocol});
      }
      return serverSocket;
    } catch (IllegalArgumentException e) {
      serverSocket.close();
      throw new TTransportException(e);
    }
  }

  public static void setKeyStore(
      TSSLTransportFactory.TSSLTransportParameters params, String keyStorePath, String keyStorePwd)
      throws TTransportException {
    setKeyStore(params, keyStorePath, keyStorePwd, protocol);
  }

  public static void setKeyStore(
      TSSLTransportFactory.TSSLTransportParameters params,
      String keyStorePath,
      String keyStorePwd,
      String sslProtocol)
      throws TTransportException {
    try {
      String protocol = resolveProtocol(sslProtocol);
      params.setKeyStore(
          keyStorePath,
          keyStorePwd,
          keyManagerType(protocol),
          detectStoreType(keyStorePath, keyStorePwd));
    } catch (GeneralSecurityException | IOException e) {
      throw new TTransportException(e);
    }
  }

  public static void setTrustStore(
      TSSLTransportFactory.TSSLTransportParameters params,
      String trustStorePath,
      String trustStorePwd)
      throws TTransportException {
    setTrustStore(params, trustStorePath, trustStorePwd, protocol);
  }

  public static void setTrustStore(
      TSSLTransportFactory.TSSLTransportParameters params,
      String trustStorePath,
      String trustStorePwd,
      String sslProtocol)
      throws TTransportException {
    try {
      String protocol = resolveProtocol(sslProtocol);
      params.setTrustStore(
          trustStorePath,
          trustStorePwd,
          trustManagerType(protocol),
          detectStoreType(trustStorePath, trustStorePwd));
    } catch (GeneralSecurityException | IOException e) {
      throw new TTransportException(e);
    }
  }

  public static SSLContext createSSLContext(
      String keyStorePath,
      String keyStorePassword,
      String trustStorePath,
      String trustStorePassword)
      throws GeneralSecurityException, IOException {
    return createSSLContext(
        keyStorePath, keyStorePassword, trustStorePath, trustStorePassword, protocol);
  }

  public static SSLContext createSSLContext(
      String keyStorePath,
      String keyStorePassword,
      String trustStorePath,
      String trustStorePassword,
      String sslProtocol)
      throws GeneralSecurityException, IOException {
    SSLContext context = SSLContext.getInstance(resolveProtocol(sslProtocol));
    KeyManager[] keyManagers =
        hasText(keyStorePath) ? loadKeyManagers(keyStorePath, keyStorePassword, sslProtocol) : null;
    TrustManager[] trustManagers =
        hasText(trustStorePath)
            ? loadTrustManagers(trustStorePath, trustStorePassword, sslProtocol)
            : null;
    context.init(keyManagers, trustManagers, null);
    return context;
  }

  /**
   * Creates a connected client socket with independent TCP connect and socket read timeouts.
   *
   * @param socketTimeout socket read timeout in milliseconds; 0 disables the timeout
   * @param connectTimeout TCP connect timeout in milliseconds; 0 disables the timeout
   */
  public static TSocket createClientSocket(
      String host,
      int port,
      int socketTimeout,
      int connectTimeout,
      String keyStorePath,
      String keyStorePassword,
      String trustStorePath,
      String trustStorePassword,
      String sslProtocol)
      throws TTransportException {
    SSLSocket socket = null;
    try {
      SSLContext context =
          createSSLContext(
              keyStorePath, keyStorePassword, trustStorePath, trustStorePassword, sslProtocol);
      SSLSocketFactory socketFactory = context.getSocketFactory();
      socket = (SSLSocket) socketFactory.createSocket();
      socket.setSoTimeout(socketTimeout);
      SSLParameters sslParameters = socket.getSSLParameters();
      sslParameters.setEndpointIdentificationAlgorithm("HTTPS");
      socket.setSSLParameters(sslParameters);
      socket.connect(new InetSocketAddress(host, port), connectTimeout);
      return new TSocket(socket);
    } catch (GeneralSecurityException | IOException e) {
      closeQuietly(socket);
      throw new TTransportException(
          TTransportException.NOT_OPEN, "Could not connect to " + host + " on port " + port, e);
    } catch (TTransportException e) {
      closeQuietly(socket);
      throw e;
    }
  }

  private static void closeQuietly(SSLSocket socket) {
    if (socket == null) {
      return;
    }
    try {
      socket.close();
    } catch (IOException ignored) {
      // Best effort while propagating the connection failure.
    }
  }

  public static KeyManager[] createKeyManagers(String keyStorePath, String keyStorePassword)
      throws GeneralSecurityException, IOException {
    return loadKeyManagers(keyStorePath, keyStorePassword);
  }

  public static TrustManager[] createTrustManagers(String trustStorePath, String trustStorePassword)
      throws GeneralSecurityException, IOException {
    return loadTrustManagers(trustStorePath, trustStorePassword);
  }

  public static String getProtocol() {
    return protocol;
  }

  public static void validateKeyStore(String keyStorePath, String keyStorePassword)
      throws TTransportException {
    validateStore(keyStorePath, keyStorePassword);
  }

  public static void validateTrustStore(String trustStorePath, String trustStorePassword)
      throws TTransportException {
    validateStore(trustStorePath, trustStorePassword);
  }

  private static KeyManager[] loadKeyManagers(String keyStorePath, String keyStorePassword)
      throws GeneralSecurityException, IOException {
    return loadKeyManagers(keyStorePath, keyStorePassword, protocol);
  }

  private static KeyManager[] loadKeyManagers(
      String keyStorePath, String keyStorePassword, String sslProtocol)
      throws GeneralSecurityException, IOException {
    KeyStore keyStore = loadStore(keyStorePath, keyStorePassword);
    KeyManagerFactory kmf =
        KeyManagerFactory.getInstance(keyManagerType(resolveProtocol(sslProtocol)));
    kmf.init(keyStore, toPassword(keyStorePassword));
    return kmf.getKeyManagers();
  }

  private static TrustManager[] loadTrustManagers(String trustStorePath, String trustStorePassword)
      throws GeneralSecurityException, IOException {
    return loadTrustManagers(trustStorePath, trustStorePassword, protocol);
  }

  private static TrustManager[] loadTrustManagers(
      String trustStorePath, String trustStorePassword, String sslProtocol)
      throws GeneralSecurityException, IOException {
    KeyStore trustStore = loadStore(trustStorePath, trustStorePassword);
    TrustManagerFactory tmf =
        TrustManagerFactory.getInstance(trustManagerType(resolveProtocol(sslProtocol)));
    tmf.init(trustStore);
    return tmf.getTrustManagers();
  }

  private static String detectStoreType(String storePath, String storePassword)
      throws GeneralSecurityException, IOException {
    return loadStore(storePath, storePassword).getType();
  }

  private static KeyStore loadStore(String storePath, String storePassword)
      throws GeneralSecurityException, IOException {
    Exception lastException = null;
    for (String storeType : storeTypeCandidates()) {
      try {
        return loadStore(storePath, storePassword, storeType);
      } catch (AccessDeniedException | FileNotFoundException e) {
        throw e;
      } catch (GeneralSecurityException | IOException e) {
        lastException = e;
      }
    }
    if (lastException instanceof GeneralSecurityException) {
      throw (GeneralSecurityException) lastException;
    }
    if (lastException instanceof IOException) {
      throw (IOException) lastException;
    }
    throw new IOException(
        RpcMessages.EXCEPTION_NO_SUPPORTED_KEYSTORE_OR_TRUSTSTORE_TYPE_IS_AVAILABLE_B6EA1528);
  }

  private static KeyStore loadStore(String storePath, String storePassword, String storeType)
      throws GeneralSecurityException, IOException {
    KeyStore store = KeyStore.getInstance(storeType);
    try (InputStream inputStream = Files.newInputStream(Path.of(storePath))) {
      store.load(inputStream, toPassword(storePassword));
    } catch (AccessDeniedException e) {
      throw new AccessDeniedException(
          RpcMessages.EXCEPTION_FAILED_TO_LOAD_KEYSTORE_OR_TRUSTSTORE_FILE_F3306313);
    } catch (FileNotFoundException | NoSuchFileException e) {
      throw new FileNotFoundException(
          RpcMessages.EXCEPTION_KEYSTORE_OR_TRUSTSTORE_FILE_NOT_FOUND_5A6845B2 + storePath);
    }
    return store;
  }

  private static void validateStore(String storePath, String storePassword)
      throws TTransportException {
    try {
      KeyStore store = loadStore(storePath, storePassword);
      Enumeration<String> aliases = store.aliases();
      while (aliases.hasMoreElements()) {
        X509Certificate cert = (X509Certificate) store.getCertificate(aliases.nextElement());
        if (cert != null) {
          cert.checkValidity();
        }
      }
    } catch (Exception e) {
      throw new TTransportException(e);
    }
  }

  private static char[] toPassword(String password) {
    return password == null ? null : password.toCharArray();
  }

  public static String normalizeProtocol(String value) {
    String trimmed = trimToEmpty(value);
    return trimmed.isEmpty() ? DEFAULT_PROTOCOL : trimmed;
  }

  public static String resolveProtocol(String value) {
    String trimmed = trimToEmpty(value);
    return trimmed.isEmpty() ? protocol : trimmed;
  }

  private static String trimToEmpty(String value) {
    return value == null ? "" : value.trim();
  }

  private static boolean hasText(String value) {
    return value != null && !value.trim().isEmpty();
  }

  private static String[] storeTypeCandidates() {
    return Stream.of(KeyStore.getDefaultType(), PKCS12_STORE_TYPE, JKS_STORE_TYPE)
        .map(String::trim)
        .map(s -> s.toUpperCase(Locale.ROOT))
        .filter(s -> !s.isEmpty())
        .distinct()
        .toArray(String[]::new);
  }

  private static String keyManagerType(String sslProtocol) {
    return isTlcpProtocol(sslProtocol)
        ? TLCP_KEY_MANAGER_TYPE
        : KeyManagerFactory.getDefaultAlgorithm();
  }

  private static String trustManagerType(String sslProtocol) {
    return isTlcpProtocol(sslProtocol)
        ? TLCP_TRUST_MANAGER_TYPE
        : TrustManagerFactory.getDefaultAlgorithm();
  }

  private static boolean isTlcpProtocol(String protocol) {
    return protocol != null && protocol.trim().toUpperCase(Locale.ROOT).startsWith("TLCP");
  }
}
