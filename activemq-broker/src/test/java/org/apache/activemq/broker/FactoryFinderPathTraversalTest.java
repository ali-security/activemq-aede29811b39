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
package org.apache.activemq.broker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.net.URI;

import javax.net.ServerSocketFactory;

import org.apache.activemq.broker.region.group.CachedMessageGroupMapFactory;
import org.apache.activemq.broker.region.group.GroupFactoryFinder;
import org.apache.activemq.broker.region.group.MessageGroupHashBucketFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.auto.AutoTcpTransportServer;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.util.osgi.Activator;
import org.junit.Test;

/**
 * Keys given to the broker factory finders may not escape the configured
 * META-INF/services directory and may only create objects of the expected type.
 */
public class FactoryFinderPathTraversalTest {

    private static final String SEPARATORS = "Provided key may not contain path separators";
    private static final String ESCAPES = "Provided key escapes the FactoryFinder configured directory";

    @Test
    public void testBrokerFactoryValidTypes() throws Exception {
        assertEquals(DefaultBrokerFactory.class, BrokerFactory.createBrokerFactoryHandler("broker").getClass());
        assertEquals(PropertiesBrokerFactory.class, BrokerFactory.createBrokerFactoryHandler("properties").getClass());
    }

    @Test
    public void testBrokerFactoryPathTraversal() throws Exception {
        // the groups directory is a sibling of the broker directory and holds
        // classes that are not BrokerFactoryHandler impls
        try {
            BrokerFactory.createBrokerFactoryHandler("../groups/simple");
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS);
        }

        try {
            BrokerFactory.createBrokerFactoryHandler("..\\groups\\simple");
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS);
        }

        try {
            BrokerFactory.createBrokerFactoryHandler("..");
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, ESCAPES);
        }
    }

    @Test
    public void testGroupFactoryValidTypes() throws Exception {
        assertEquals(SimpleMessageGroupMapFactory.class,
                GroupFactoryFinder.createMessageGroupMapFactory("simple").getClass());
        assertEquals(MessageGroupHashBucketFactory.class,
                GroupFactoryFinder.createMessageGroupMapFactory("bucket").getClass());
        CachedMessageGroupMapFactory cached = (CachedMessageGroupMapFactory)
                GroupFactoryFinder.createMessageGroupMapFactory("cached?cacheSize=10");
        assertEquals(10, cached.getCacheSize());
    }

    @Test
    public void testGroupFactoryPathTraversal() throws Exception {
        // the broker directory holds classes that are not MessageGroupMapFactory impls
        try {
            GroupFactoryFinder.createMessageGroupMapFactory("../broker/broker");
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS);
        }

        // a relative path is never allowed, even if it leads back to the groups directory
        try {
            GroupFactoryFinder.createMessageGroupMapFactory("../groups/simple");
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS);
        }

        try {
            GroupFactoryFinder.createMessageGroupMapFactory("..?cacheSize=10");
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, ESCAPES);
        }
    }

    @Test
    public void testAutoTransportPathTraversal() throws Exception {
        AutoTcpTransportServer server = new AutoTcpTransportServer(new TcpTransportFactory(),
                new URI("auto://localhost:0"), ServerSocketFactory.getDefault(), null, null);

        // valid keys still work
        assertEquals(OpenWireFormatFactory.class, server.findWireFormatFactory("default", null).getClass());
        assertEquals(TcpTransportFactory.class, server.findTransportFactory("", null).getClass());

        try {
            server.findWireFormatFactory("../groups/simple", null);
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS);
        }

        try {
            server.findTransportFactory("../groups/simple", null);
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS);
        }

        try {
            server.findWireFormatFactory("..", null);
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, ESCAPES);
        }
    }

    @Test
    public void testOsgiObjectFactoryPathTraversal() throws Exception {
        Activator activator = new Activator();

        try {
            activator.create("META-INF/services/org/apache/activemq/transport/frametranslator/../../broker/broker");
            fail("should have failed");
        } catch (InstantiationException e) {
            assertEquals(ESCAPES, e.getMessage());
        }

        try {
            activator.create("META-INF/services/org/apache/activemq/broker/..\\groups\\simple");
            fail("should have failed");
        } catch (InstantiationException e) {
            assertEquals(SEPARATORS, e.getMessage());
        }

        // a valid path is still looked up in the registered bundles (none here)
        try {
            activator.create("META-INF/services/org/apache/activemq/broker/broker");
            fail("should have failed");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("Service not found"));
        }
    }

    private static void assertRejected(IOException e, String message) {
        Throwable cause = e.getCause();
        assertTrue("Unexpected cause: " + cause, cause instanceof InstantiationException);
        assertEquals(message, cause.getMessage());
    }
}
