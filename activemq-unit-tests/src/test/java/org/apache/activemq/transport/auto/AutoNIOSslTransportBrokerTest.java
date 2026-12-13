/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.transport.auto;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import javax.net.ssl.HandshakeCompletedEvent;
import javax.net.ssl.HandshakeCompletedListener;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import junit.framework.Test;
import junit.textui.TestRunner;

import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.TransportBrokerTestSupport;
import org.apache.activemq.util.ByteSequence;
import org.apache.activemq.util.NioSslTestUtil;
import org.apache.activemq.util.Wait;

public class AutoNIOSslTransportBrokerTest extends TransportBrokerTestSupport {

    public static final String KEYSTORE_TYPE = "jks";
    public static final String PASSWORD = "password";
    public static final String SERVER_KEYSTORE = "src/test/resources/server.keystore";
    public static final String TRUST_KEYSTORE = "src/test/resources/client.keystore";

    @Override
    protected String getBindLocation() {
        return "auto+nio+ssl://localhost:0?transport.soWriteTimeout=20000";
    }

    @Override
    protected URI getBindURI() throws URISyntaxException {
        return new URI("auto+nio+ssl://localhost:0?soWriteTimeout=20000");
    }

    @Override
    protected void setUp() throws Exception {
        System.setProperty("javax.net.ssl.trustStore", TRUST_KEYSTORE);
        System.setProperty("javax.net.ssl.trustStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.trustStoreType", KEYSTORE_TYPE);
        System.setProperty("javax.net.ssl.keyStore", SERVER_KEYSTORE);
        System.setProperty("javax.net.ssl.keyStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.keyStoreType", KEYSTORE_TYPE);

        maxWait = 10000;
        super.setUp();
    }

    /**
     * A TLSv1.2 renegotiation started by the client before it sent the bytes
     * used to detect the protocol must be processed while the auto+nio+ssl
     * transport is still detecting the protocol. The broker must not stall
     * in NEED_TASK / NEED_WRAP and the connection must still be established.
     */
    public void testSslHandshakeRenegotiationDuringProtocolDetection() throws Exception {
        final SSLSocket socket = createTlsv12Socket();
        try {
            final CountDownLatch renegotiated = new CountDownLatch(1);
            socket.addHandshakeCompletedListener(new HandshakeCompletedListener() {
                @Override
                public void handshakeCompleted(HandshakeCompletedEvent event) {
                    renegotiated.countDown();
                }
            });

            // The client only processes the handshake messages of the broker while
            // reading, the first command sent by the broker is its WireFormatInfo
            final AtomicReference<Object> received = new AtomicReference<Object>();
            final CountDownLatch receivedLatch = new CountDownLatch(1);
            Thread reader = new Thread(new Runnable() {
                @Override
                public void run() {
                    try {
                        OpenWireFormat format = (OpenWireFormat) new OpenWireFormatFactory().createWireFormat();
                        received.set(format.unmarshal(new DataInputStream(socket.getInputStream())));
                    } catch (Throwable e) {
                        received.set(e);
                    } finally {
                        receivedLatch.countDown();
                    }
                }
            }, "AutoNIOSslTransportBrokerTest reader");
            reader.setDaemon(true);
            reader.start();

            // Renegotiate before any protocol bytes were sent so the broker is
            // still detecting the protocol
            socket.startHandshake();
            assertTrue("TLS renegotiation stalled during protocol detection",
                    renegotiated.await(10, TimeUnit.SECONDS));

            // The protocol must still be detected and the connection established
            sendWireFormatInfo(socket);
            assertTrue("No response from the broker", receivedLatch.await(10, TimeUnit.SECONDS));
            assertTrue("Unexpected response: " + received.get(), received.get() instanceof WireFormatInfo);

            assertTrue("Connection was not established", waitForConnection());
            NioSslTestUtil.checkHandshakeStatusAdvances(getStartedConnector(), socket);
        } finally {
            socket.close();
        }
    }

    /**
     * Application data received while a TLSv1.2 renegotiation started by the
     * client is waiting for the next handshake message of the client
     * (NEED_UNWRAP) must still be processed by the auto+nio+ssl transport
     * while detecting the protocol instead of looping on the buffered data.
     */
    public void testApplicationDataDuringSslHandshakeRenegotiationIsDetected() throws Exception {
        final SSLSocket socket = createTlsv12Socket();
        try {
            // Renegotiate but never read, so the client never answers the
            // handshake messages of the broker
            socket.startHandshake();

            // give the broker time to process the renegotiation request
            Thread.sleep(1000);

            // TLSv1.2 allows application data while the renegotiation is in progress,
            // write from another thread so a blocked write can't hang the test
            Thread writer = new Thread(new Runnable() {
                @Override
                public void run() {
                    try {
                        sendWireFormatInfo(socket);
                    } catch (IOException e) {
                    }
                }
            }, "AutoNIOSslTransportBrokerTest writer");
            writer.setDaemon(true);
            writer.start();

            assertTrue("Protocol was not detected", waitForConnection());
        } finally {
            socket.close();
        }
    }

    private SSLSocket createTlsv12Socket() throws Exception {
        int port = connector.getServer().getConnectURI().getPort();
        SSLSocket socket = (SSLSocket) SSLSocketFactory.getDefault().createSocket("localhost", port);
        socket.setEnabledProtocols(new String[] {"TLSv1.2"});
        socket.startHandshake();
        assertEquals("TLSv1.2", socket.getSession().getProtocol());
        return socket;
    }

    private static void sendWireFormatInfo(SSLSocket socket) throws IOException {
        OpenWireFormat format = (OpenWireFormat) new OpenWireFormatFactory().createWireFormat();
        ByteSequence sequence = format.marshal(format.getPreferedWireFormatInfo());
        OutputStream out = socket.getOutputStream();
        out.write(sequence.getData(), sequence.getOffset(), sequence.getLength());
        out.flush();
    }

    private boolean waitForConnection() throws Exception {
        final TransportConnector started = getStartedConnector();
        return Wait.waitFor(new Wait.Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                return started.getConnections().size() == 1;
            }
        }, 10000, 100);
    }

    // The broker tracks the connections on the connector instance it started
    private TransportConnector getStartedConnector() throws Exception {
        return broker.getTransportConnectorByScheme(getBindURI().getScheme());
    }

    public static Test suite() {
        return suite(AutoNIOSslTransportBrokerTest.class);
    }

    public static void main(String[] args) {
        TestRunner.run(suite());
    }


}
