/*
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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import javax.jms.DeliveryMode;
import javax.jms.ExceptionListener;
import javax.jms.JMSException;
import javax.jms.MapMessage;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.MessageFormatException;
import javax.jms.MessageProducer;
import javax.jms.QueueBrowser;
import javax.jms.Session;
import javax.jms.StreamMessage;
import javax.jms.TextMessage;
import javax.jms.Topic;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.MessageReference;
import org.apache.activemq.broker.region.Subscription;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.util.ByteArrayOutputStream;
import org.apache.activemq.util.ByteSequence;
import org.apache.activemq.util.ByteSequenceData;
import org.apache.activemq.util.MarshallingSupport;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Messages with marshalled properties or a marshalled body that declare sizes that the
 * received data can't back must be rejected by the broker before anything unmarshals
 * them, CVE-2026-53917
 */
public class MarshalledMessageValidationTest {

    private static final String SELECTOR = "stringProperty = 'a'";
    private static final String REMAINING_ERROR = "Read is greater than remaining available data in the stream";

    private BrokerService brokerService;
    private URI connectUri;
    private final AtomicInteger dlqCount = new AtomicInteger();
    private final List<ActiveMQConnection> connections = new ArrayList<ActiveMQConnection>();

    @Before
    public void setUp() throws Exception {
        dlqCount.set(0);
        brokerService = new BrokerService();
        brokerService.setPersistent(false);
        brokerService.setUseJmx(false);
        brokerService.setPlugins(new BrokerPlugin[] {new BrokerPluginSupport() {
            @Override
            public Broker installPlugin(Broker broker) {
                return new BrokerFilter(broker) {
                    @Override
                    public boolean sendToDeadLetterQueue(ConnectionContext context, MessageReference messageReference,
                            Subscription subscription, Throwable poisonCause) {
                        dlqCount.getAndIncrement();
                        return super.sendToDeadLetterQueue(context, messageReference, subscription, poisonCause);
                    }
                };
            }
        }});
        TransportConnector connector = brokerService.addConnector("tcp://localhost:0");
        brokerService.start();
        brokerService.waitUntilStarted();
        connectUri = connector.getPublishableConnectURI();
    }

    @After
    public void tearDown() throws Exception {
        for (ActiveMQConnection connection : connections) {
            try {
                connection.close();
            } catch (Exception ignored) {
            }
        }
        if (brokerService != null) {
            brokerService.stop();
            brokerService.waitUntilStopped();
        }
    }

    // A property map that declares Integer.MAX_VALUE entries but holds just one, the selector
    // evaluation of the consumer would make the broker unmarshal it and allocate the map
    @Test(timeout = 60000)
    public void testHugePropertyMapSizeIsRejected() throws Exception {
        ActiveMQConnection connection = createConnection(true);
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
        MessageConsumer consumer = session.createConsumer(dest, SELECTOR);
        MessageProducer producer = session.createProducer(dest);

        ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage("crafted");
        message.setMarshalledProperties(properties(Integer.MAX_VALUE, new byte[0]));
        JMSException error = assertSendRejected(producer, message);
        assertTrue(error.getMessage(), error.getMessage().contains("properties"));

        // the connection is still usable
        TextMessage good = session.createTextMessage("good");
        good.setStringProperty("stringProperty", "a");
        producer.send(good);
        Message received = consumer.receive(5000);
        assertNotNull(received);
        assertEquals("good", ((TextMessage) received).getText());
        assertNull(consumer.receive(100));

        assertDestinationEmpty(dest, 1);
    }

    // Every crafted value of the property map must be rejected
    @Test(timeout = 60000)
    public void testCraftedPropertyValuesAreRejected() throws Exception {
        ActiveMQConnection connection = createConnection(true);
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
        MessageConsumer consumer = session.createConsumer(dest, SELECTOR);
        MessageProducer producer = session.createProducer(dest);

        List<ByteSequence> payloads = new ArrayList<ByteSequence>();
        payloads.add(properties(2, value(MarshallingSupport.MAP_TYPE, Integer.MAX_VALUE)));
        payloads.add(properties(2, value(MarshallingSupport.LIST_TYPE, Integer.MAX_VALUE)));
        payloads.add(properties(2, value(MarshallingSupport.BYTE_ARRAY_TYPE, Integer.MAX_VALUE)));
        payloads.add(properties(2, value(MarshallingSupport.BIG_STRING_TYPE, Integer.MAX_VALUE)));
        payloads.add(properties(2, value(MarshallingSupport.BYTE_ARRAY_TYPE, -1)));
        payloads.add(properties(2, value(MarshallingSupport.LIST_TYPE, -1)));
        payloads.add(properties(2, nestedValue(MarshallingSupport.BIG_STRING_TYPE, Integer.MAX_VALUE)));
        payloads.add(properties(2, nestedValue(MarshallingSupport.BYTE_ARRAY_TYPE, Integer.MAX_VALUE)));
        payloads.add(properties(2, deeplyNestedValue(50000)));

        for (ByteSequence payload : payloads) {
            ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage("crafted");
            message.setMarshalledProperties(payload);
            assertSendRejected(producer, message);
        }

        TextMessage good = session.createTextMessage("good");
        good.setStringProperty("stringProperty", "a");
        producer.send(good);
        Message received = consumer.receive(5000);
        assertNotNull(received);
        assertEquals("good", ((TextMessage) received).getText());
        assertNull(consumer.receive(100));

        assertDestinationEmpty(dest, 1);
    }

    // A message carried by the sent message is unmarshaled whenever the sent message is
    // logged, so it must be rejected as well
    @Test(timeout = 60000)
    public void testCraftedCarriedMessageIsRejected() throws Exception {
        ActiveMQConnection connection = createConnection(true);
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
        MessageConsumer consumer = session.createConsumer(dest);
        MessageProducer producer = session.createProducer(dest);

        ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage("carrier");
        message.setStringProperty("stringProperty", "a");
        message.setDataStructure(craftedMessage());
        JMSException error = assertSendRejected(producer, message);
        assertTrue(error.getMessage(), error.getMessage().contains(REMAINING_ERROR));

        // a valid carried message is accepted
        ActiveMQMessage carried = new ActiveMQMessage();
        carried.setStringProperty("carried", "value");
        carried.beforeMarshall(null);
        ActiveMQTextMessage good = (ActiveMQTextMessage) session.createTextMessage("good");
        good.setDataStructure(carried);
        producer.send(good);
        Message received = consumer.receive(5000);
        assertNotNull(received);
        assertEquals("good", ((TextMessage) received).getText());
        ActiveMQMessage receivedCarried = (ActiveMQMessage) ((ActiveMQMessage) received).getDataStructure();
        assertNotNull(receivedCarried);
        assertEquals("value", receivedCarried.getStringProperty("carried"));
        assertNull(consumer.receive(100));

        assertDestinationEmpty(dest, 1);
    }

    @Test(timeout = 60000)
    public void testUnmarshalQueueSubscription() throws Exception {
        testUnmarshalFail("test.queue", true, false);
        assertEquals(0, dlqCount.get());
    }

    @Test(timeout = 60000)
    public void testUnmarshalTopicSubscription() throws Exception {
        testUnmarshalFail("test.topic", false, false);
        assertEquals(0, dlqCount.get());
    }

    @Test(timeout = 60000)
    public void testUnmarshalDurableSubscription() throws Exception {
        testUnmarshalFail("test.topic", false, true);
        assertEquals(0, dlqCount.get());
    }

    // queue browsers only see the good messages as the corrupt ones never got onto the queue
    @Test(timeout = 60000)
    public void testUnmarshalQueueBrowseSubscription() throws Exception {
        ActiveMQConnection connection = createConnection(true, "client");
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
        MessageProducer producer = session.createProducer(dest);

        sendMixedMessages(session, producer, 100);

        QueueBrowser browser = session.createBrowser((javax.jms.Queue) dest, SELECTOR);
        Enumeration<?> enumeration = browser.getEnumeration();
        int i = 0;
        int browsed = 0;
        while (enumeration.hasMoreElements()) {
            // skip expected bad message
            if (i % 5 == 0) {
                i++;
            }
            Message message = (Message) enumeration.nextElement();
            assertNotNull(message);
            assertEquals(i, message.getIntProperty("count"));
            i++;
            browsed++;
        }
        assertEquals(80, browsed);

        Destination destination = brokerService.getDestination(dest);
        assertEquals(80, destination.getDestinationStatistics().getMessages().getCount());
        assertEquals(0, dlqCount.get());
    }

    @Test(timeout = 60000)
    public void testMultipleTopicSubs() throws Exception {
        testMultipleSubs(false);
    }

    @Test(timeout = 60000)
    public void testMultipleDurableSubs() throws Exception {
        testMultipleSubs(true);
    }

    // An xpath selector makes the broker unmarshal the text body
    @Test(timeout = 60000)
    public void testXpath() throws Exception {
        ActiveMQConnection connection = createConnection(true);
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
        MessageProducer producer = session.createProducer(dest);
        MessageConsumer consumer = session.createConsumer(dest, "XPATH '//books//book[@lang=''en'']'");

        String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><books><book lang=\"en\">ABC</book></books>";
        ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage(xml);
        message.storeContentAndClear();
        message.setContent(withDeclaredSize(message.getContent(), Integer.MAX_VALUE));
        JMSException error = assertSendRejected(producer, message);
        assertTrue(error.getMessage(), error.getMessage().contains("body"));
        assertNull(consumer.receive(100));

        producer.send(session.createTextMessage(xml));
        Message received = consumer.receive(5000);
        assertNotNull(received);
        assertEquals(xml, ((TextMessage) received).getText());

        assertDestinationEmpty(dest, 1);
    }

    @Test(timeout = 60000)
    public void testCraftedMapMessageBodyIsRejected() throws Exception {
        ActiveMQConnection connection = createConnection(true);
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
        MessageProducer producer = session.createProducer(dest);
        MessageConsumer consumer = session.createConsumer(dest);

        ActiveMQMapMessage crafted = (ActiveMQMapMessage) session.createMapMessage();
        crafted.setContent(properties(Integer.MAX_VALUE, new byte[0]));
        JMSException error = assertSendRejected(producer, crafted);
        assertTrue(error.getMessage(), error.getMessage().contains("body"));

        crafted = (ActiveMQMapMessage) session.createMapMessage();
        crafted.setContent(properties(2, value(MarshallingSupport.BYTE_ARRAY_TYPE, Integer.MAX_VALUE)));
        assertSendRejected(producer, crafted);

        MapMessage good = session.createMapMessage();
        good.setString("string", "value");
        good.setBytes("bytes", new byte[] {1, 2, 3});
        good.setObject("list", Arrays.<Object>asList("one", Integer.valueOf(2)));
        producer.send(good);
        MapMessage received = (MapMessage) consumer.receive(5000);
        assertNotNull(received);
        assertEquals("value", received.getString("string"));
        assertArrayEquals(new byte[] {1, 2, 3}, received.getBytes("bytes"));
        assertEquals(Arrays.<Object>asList("one", Integer.valueOf(2)), received.getObject("list"));
        assertNull(consumer.receive(100));

        assertDestinationEmpty(dest, 1);
    }

    @Test(timeout = 60000)
    public void testCraftedTextAndStreamMessageBodyIsRejected() throws Exception {
        ActiveMQConnection connection = createConnection(true);
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
        MessageProducer producer = session.createProducer(dest);
        MessageConsumer consumer = session.createConsumer(dest);

        ActiveMQTextMessage craftedText = (ActiveMQTextMessage) session.createTextMessage();
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("text");
        out.close();
        craftedText.setContent(bytesOut.toByteSequence());
        assertSendRejected(producer, craftedText);

        ActiveMQStreamMessage craftedStream = (ActiveMQStreamMessage) session.createStreamMessage();
        bytesOut = new ByteArrayOutputStream();
        out = new DataOutputStream(bytesOut);
        MarshallingSupport.marshalString(out, "value");
        out.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("text");
        out.close();
        craftedStream.setContent(bytesOut.toByteSequence());
        assertSendRejected(producer, craftedStream);

        producer.send(session.createTextMessage("good"));
        StreamMessage goodStream = session.createStreamMessage();
        goodStream.writeString("value");
        goodStream.writeBytes(new byte[] {1, 2, 3});
        goodStream.writeLong(4);
        producer.send(goodStream);

        TextMessage receivedText = (TextMessage) consumer.receive(5000);
        assertNotNull(receivedText);
        assertEquals("good", receivedText.getText());
        StreamMessage receivedStream = (StreamMessage) consumer.receive(5000);
        assertNotNull(receivedStream);
        assertEquals("value", receivedStream.readString());
        assertArrayEquals(new byte[] {1, 2, 3}, (byte[]) receivedStream.readObject());
        assertEquals(4, receivedStream.readLong());
        assertNull(consumer.receive(100));

        assertDestinationEmpty(dest, 2);
    }

    // Compressed bodies are accepted as before
    @Test(timeout = 60000)
    public void testCompressedMessagesAreAccepted() throws Exception {
        ActiveMQConnection connection = createConnection(true);
        connection.setUseCompression(true);
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
        MessageProducer producer = session.createProducer(dest);
        MessageConsumer consumer = session.createConsumer(dest, SELECTOR);

        MapMessage map = session.createMapMessage();
        map.setString("string", "value");
        map.setStringProperty("stringProperty", "a");
        producer.send(map);
        TextMessage text = session.createTextMessage("text");
        text.setStringProperty("stringProperty", "a");
        producer.send(text);

        MapMessage receivedMap = (MapMessage) consumer.receive(5000);
        assertNotNull(receivedMap);
        assertTrue(((ActiveMQMessage) receivedMap).isCompressed());
        assertEquals("value", receivedMap.getString("string"));
        TextMessage receivedText = (TextMessage) consumer.receive(5000);
        assertNotNull(receivedText);
        assertEquals("text", receivedText.getText());
    }

    // An async send that is rejected is reported to the exception listener and doesn't
    // close the connection
    @Test(timeout = 60000)
    public void testAsyncSendIsRejected() throws Exception {
        ActiveMQConnection connection = createConnection(false);
        final AtomicReference<JMSException> asyncError = new AtomicReference<JMSException>();
        final CountDownLatch errorLatch = new CountDownLatch(1);
        connection.setExceptionListener(new ExceptionListener() {
            @Override
            public void onException(JMSException exception) {
                asyncError.compareAndSet(null, exception);
                errorLatch.countDown();
            }
        });
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
        MessageProducer producer = session.createProducer(dest);
        producer.setDeliveryMode(DeliveryMode.NON_PERSISTENT);
        MessageConsumer consumer = session.createConsumer(dest, SELECTOR);

        ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage("crafted");
        message.setMarshalledProperties(properties(Integer.MAX_VALUE, new byte[0]));
        producer.send(message);

        assertTrue(errorLatch.await(10, TimeUnit.SECONDS));
        assertTrue(String.valueOf(asyncError.get()), asyncError.get() instanceof MessageFormatException);
        assertTrue(asyncError.get().getMessage(), asyncError.get().getMessage().contains(REMAINING_ERROR));

        TextMessage good = session.createTextMessage("good");
        good.setStringProperty("stringProperty", "a");
        producer.send(good);
        Message received = consumer.receive(5000);
        assertNotNull(received);
        assertEquals("good", ((TextMessage) received).getText());
        assertNull(consumer.receive(100));
        assertFalse(connection.isClosed());
        assertFalse(connection.isTransportFailed());
    }

    // A rejected send in a transaction rolls back the transaction, the broker logs the
    // rejected message (and what it carries) when it does so
    @Test(timeout = 60000)
    public void testTransactedSendIsRejected() throws Exception {
        ActiveMQConnection connection = createConnection(false);
        Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
        MessageProducer producer = session.createProducer(dest);

        ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage("crafted");
        message.setMarshalledProperties(properties(Integer.MAX_VALUE, new byte[0]));
        message.setDataStructure(craftedMessage());
        producer.send(message);
        try {
            session.commit();
            fail("The transaction should have been rolled back");
        } catch (JMSException expected) {
        }

        Session other = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        MessageConsumer consumer = other.createConsumer(dest);
        other.createProducer(dest).send(other.createTextMessage("good"));
        Message received = consumer.receive(5000);
        assertNotNull(received);
        assertEquals("good", ((TextMessage) received).getText());
        assertNull(consumer.receive(100));
        assertFalse(connection.isClosed());
    }

    private void testMultipleSubs(boolean durable) throws Exception {
        ActiveMQConnection connection = createConnection(true, "client");
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createTopic("topic");
        MessageProducer producer = session.createProducer(dest);
        MessageConsumer selectorConsumer = durable
                ? session.createDurableSubscriber((Topic) dest, "sub", SELECTOR, false)
                : session.createConsumer(dest, SELECTOR);
        MessageConsumer consumer = durable
                ? session.createDurableSubscriber((Topic) dest, "sub2")
                : session.createConsumer(dest);

        for (int i = 0; i < 10; i++) {
            ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage("test-message");
            message.setIntProperty("count", i);
            message.setStringProperty("stringProperty", "a");
            corruptProperties(message);
            assertSendRejected(producer, message);
        }

        // nothing got onto the topic
        assertNull(consumer.receive(100));
        assertNull(selectorConsumer.receive(100));

        final Destination destination = brokerService.getDestination(dest);
        assertEquals(0, destination.getDestinationStatistics().getEnqueues().getCount());
        assertEquals(0, destination.getDestinationStatistics().getMessages().getCount());
        assertEquals(0, dlqCount.get());
    }

    private void testUnmarshalFail(String destName, boolean queue, boolean durable) throws Exception {
        ActiveMQConnection connection = createConnection(true, "client");
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = queue ? (ActiveMQDestination) session.createQueue(destName)
                : (ActiveMQDestination) session.createTopic(destName);
        MessageProducer producer = session.createProducer(dest);
        MessageConsumer consumer = durable
                ? session.createDurableSubscriber((Topic) dest, "sub", SELECTOR, false)
                : session.createConsumer(dest, SELECTOR);

        // Mix good and bad messages to ensure the good ones are still received
        sendMixedMessages(session, producer, 100);

        for (int i = 0; i < 100; i++) {
            // skip expected bad message
            if (i % 5 == 0) {
                i++;
            }
            Message message = consumer.receive(5000);
            assertNotNull(message);
            assertEquals(i, message.getIntProperty("count"));
        }
        assertNull(consumer.receive(100));

        assertDestinationEmpty(dest, 80);
    }

    // sends the given number of messages where every fifth one has corrupt properties
    private void sendMixedMessages(Session session, MessageProducer producer, int count) throws Exception {
        int rejected = 0;
        for (int i = 0; i < count; i++) {
            ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage("test-message");
            message.setIntProperty("count", i);
            message.setStringProperty("stringProperty", "a");

            if (i % 5 == 0) {
                corruptProperties(message);
                assertSendRejected(producer, message);
                rejected++;
            } else {
                producer.send(message);
            }
        }
        assertEquals(count / 5, rejected);
    }

    private void assertDestinationEmpty(ActiveMQDestination dest, long enqueued) throws Exception {
        final Destination destination = brokerService.getDestination(dest);
        assertTrue(Wait.waitFor(new Wait.Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                return destination.getDestinationStatistics().getMessages().getCount() == 0;
            }
        }, 5000, 10));
        assertEquals(enqueued, destination.getDestinationStatistics().getEnqueues().getCount());
        assertEquals(0, dlqCount.get());
    }

    private static JMSException assertSendRejected(MessageProducer producer, Message message) {
        try {
            producer.send(message);
            fail("The broker should have rejected the message");
            return null;
        } catch (JMSException e) {
            assertTrue(String.valueOf(e), e instanceof MessageFormatException);
            assertTrue(e.getMessage(), e.getMessage().contains("Invalid marshalled message"));
            return e;
        }
    }

    private ActiveMQConnection createConnection(boolean syncSend) throws JMSException {
        return createConnection(syncSend, null);
    }

    private ActiveMQConnection createConnection(boolean syncSend, String clientId) throws JMSException {
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(connectUri);
        factory.setAlwaysSyncSend(syncSend);
        ActiveMQConnection connection = (ActiveMQConnection) factory.createConnection();
        connections.add(connection);
        if (clientId != null) {
            connection.setClientID(clientId);
        }
        connection.start();
        return connection;
    }

    // a message with properties that declare a huge list and a text body that declares a huge string
    private static ActiveMQTextMessage craftedMessage() throws IOException {
        ActiveMQTextMessage crafted = new ActiveMQTextMessage();
        crafted.setMarshalledProperties(properties(2, value(MarshallingSupport.LIST_TYPE, Integer.MAX_VALUE)));
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("text");
        out.close();
        crafted.setContent(bytesOut.toByteSequence());
        return crafted;
    }

    // marshal the properties and then declare a large number of entries in the map
    private static void corruptProperties(ActiveMQMessage message) throws IOException {
        message.beforeMarshall(null);
        message.setMarshalledProperties(withDeclaredSize(message.getMarshalledProperties(), 1024 * 1024));
    }

    // a copy of the data where the leading size is replaced
    private static ByteSequence withDeclaredSize(ByteSequence data, int size) throws IOException {
        byte[] copy = new byte[data.getLength()];
        System.arraycopy(data.getData(), data.getOffset(), copy, 0, data.getLength());
        ByteSequenceData.writeIntBig(new ByteSequence(copy), size);
        return new ByteSequence(copy);
    }

    // a property map which declares the given number of entries, starting with
    // stringProperty = 'a' followed by the given encoded entry
    private static ByteSequence properties(int size, byte[] entry) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeInt(size);
        out.writeUTF("stringProperty");
        MarshallingSupport.marshalString(out, "a");
        out.write(entry);
        out.close();
        return bytesOut.toByteSequence();
    }

    // an entry of the given type and declared size followed by just a few bytes of data
    private static byte[] value(byte type, int size) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeUTF("crafted");
        out.writeByte(type);
        out.writeInt(size);
        out.writeBytes("abc");
        out.close();
        return bytesOut.toByteArray();
    }

    // an entry holding a list with a value of the given type and declared size
    private static byte[] nestedValue(byte type, int size) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeUTF("crafted");
        out.writeByte(MarshallingSupport.LIST_TYPE);
        out.writeInt(1);
        out.writeByte(type);
        out.writeInt(size);
        out.writeBytes("abc");
        out.close();
        return bytesOut.toByteArray();
    }

    // an entry holding the given number of nested maps
    private static byte[] deeplyNestedValue(int depth) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeUTF("crafted");
        for (int i = 0; i < depth; i++) {
            out.writeByte(MarshallingSupport.MAP_TYPE);
            out.writeInt(1);
            out.writeUTF("k");
        }
        out.writeByte(MarshallingSupport.NULL);
        out.close();
        return bytesOut.toByteArray();
    }
}
