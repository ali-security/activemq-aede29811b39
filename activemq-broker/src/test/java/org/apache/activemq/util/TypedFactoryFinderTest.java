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
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;

import org.apache.activemq.broker.region.group.MessageGroupMapFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.tcp.SslTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.junit.Test;

public class TypedFactoryFinderTest {

    private static final String TRANSPORT_FACTORY_PATH = "META-INF/services/org/apache/activemq/transport/";
    private static final String WIREFORMAT_FACTORY_PATH = "META-INF/services/org/apache/activemq/wireformat/";
    private static final String GROUP_FACTORY_PATH = "META-INF/services/org/apache/activemq/groups/";

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<TransportFactory>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("../../tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal2() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<TransportFactory>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("..");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory",
                    e.getMessage());
        }
    }

    @Test
    public void testPathTraversal3() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<TransportFactory>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        // test backslashes as well
        try {
            finder.newInstance("..\\..\\tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // A key that traverses into a sibling service directory holding a class of
    // another type must not be loaded
    @Test
    public void testPathTraversalToOtherServiceDirectory() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<TransportFactory>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("../groups/simple");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    @Test
    public void testNullKey() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<TransportFactory>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance(null);
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not be null", e.getMessage());
        }
    }

    @Test(expected = NullPointerException.class)
    public void testNullPath() {
        new TypedFactoryFinder<TransportFactory>(null, TransportFactory.class);
    }

    @Test(expected = NullPointerException.class)
    public void testNullRequiredType() {
        new TypedFactoryFinder<TransportFactory>(TRANSPORT_FACTORY_PATH, null);
    }

    // Verify interface check works to at least verify that
    // any classes loaded will implement/extend the required type
    @Test
    public void testInterfaceMismatch() throws Exception {
        // use wrong interface type, WIREFORMAT_FACTORY_PATH should be of type WireFormatFactory
        // and not TransportFactory
        TypedFactoryFinder<TransportFactory> factory = new TypedFactoryFinder<TransportFactory>(
                WIREFORMAT_FACTORY_PATH, TransportFactory.class);
        // This is a valid impl in the wireformat directory, but it isn't a TransportFactory type
        try {
            factory.newInstance("default");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertTrue(e.getMessage().contains("OpenWireFormatFactory is not assignable to class " +
                    TransportFactory.class.getName()));
        }
    }

    @Test
    public void testInterfaceMismatchGroups() throws Exception {
        // the groups directory holds MessageGroupMapFactory impls which are not TransportFactory
        TypedFactoryFinder<TransportFactory> factory = new TypedFactoryFinder<TransportFactory>(
                GROUP_FACTORY_PATH, TransportFactory.class);
        try {
            factory.newInstance("simple");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertTrue(e.getMessage().contains(SimpleMessageGroupMapFactory.class.getName()
                    + " is not assignable to class " + TransportFactory.class.getName()));
        }
    }

    @Test
    public void testValidateClass() throws Exception {
        TypedFactoryFinder.validateClass(TcpTransportFactory.class, TransportFactory.class);
        try {
            TypedFactoryFinder.validateClass(SimpleMessageGroupMapFactory.class, TransportFactory.class);
            fail("should have failed validation");
        } catch (InstantiationException e) {
            assertEquals("Class " + SimpleMessageGroupMapFactory.class + " is not assignable to "
                    + TransportFactory.class, e.getMessage());
        }
    }

    @Test
    public void testContainsPathSeparators() {
        assertTrue(TypedFactoryFinder.containsPathSeparators("../tcp"));
        assertTrue(TypedFactoryFinder.containsPathSeparators("..\\tcp"));
        assertTrue(TypedFactoryFinder.containsPathSeparators("a/b"));
        assertFalse(TypedFactoryFinder.containsPathSeparators("tcp"));
        assertFalse(TypedFactoryFinder.containsPathSeparators("auto+nio+ssl"));
    }

    // Test that valid keys of the required type can still be loaded
    @Test
    public void testValidKeys() throws Exception {
        TypedFactoryFinder<TransportFactory> finder = new TypedFactoryFinder<TransportFactory>(
                TRANSPORT_FACTORY_PATH, TransportFactory.class);
        assertEquals(TransportFactory.class, finder.getRequiredType());
        assertEquals(TcpTransportFactory.class, finder.newInstance("tcp").getClass());
        assertEquals(SslTransportFactory.class, finder.newInstance("ssl").getClass());
        // should not contain backslashes, even on Windows
        assertFalse(finder.resolvePath("tcp").contains("\\"));
        assertEquals(TRANSPORT_FACTORY_PATH + "tcp", finder.resolvePath("tcp"));

        try {
            // abc is a valid key but we should not be able to find it
            finder.newInstance("abc");
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("Could not find factory class for resource"));
        }

        TypedFactoryFinder<MessageGroupMapFactory> groupFinder = new TypedFactoryFinder<MessageGroupMapFactory>(
                GROUP_FACTORY_PATH, MessageGroupMapFactory.class);
        assertEquals(SimpleMessageGroupMapFactory.class, groupFinder.newInstance("simple").getClass());
    }

    @Test
    public void testBackslashReplace() throws Exception {
        // Forward slashes are usually used but this test uses backslashes to
        // test that resolvePath() will replace any backslashes
        String backslashPath = GROUP_FACTORY_PATH.replace("/", "\\");
        TypedFactoryFinder<MessageGroupMapFactory> finder = new TypedFactoryFinder<MessageGroupMapFactory>(
                backslashPath, MessageGroupMapFactory.class);
        assertNotNull(finder.newInstance("simple"));
        // should not contain backslashes
        assertFalse(finder.resolvePath("simple").contains("\\"));
    }
}
