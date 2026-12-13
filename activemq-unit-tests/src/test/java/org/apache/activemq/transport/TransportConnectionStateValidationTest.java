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
package org.apache.activemq.transport;


import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;

import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Session;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.ActiveMQSession;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnection;
import org.apache.activemq.broker.TransportConnectionState;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTempQueue;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConsumerControl;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.ExceptionResponse;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.ProducerId;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.RemoveInfo;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.state.SessionState;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;

public class TransportConnectionStateValidationTest {

    private static final Logger LOG = LoggerFactory.getLogger(
            TransportConnectionStateValidationTest.class);

    private TransportConnector connector;
    private URI connectionURI;
    private BrokerService brokerService;
    private final AtomicInteger counter = new AtomicInteger();

    @Before
    public void setUp() throws Exception {
        startBroker();
    }

    @After
    public void stopBroker() throws Exception {
        if (brokerService != null) {
            brokerService.stop();
        }
    }

    @Test
    public void testMismatchedConsumerProducer() throws Exception {

        ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(connectionURI);
        ActiveMQConnection conn1 = (ActiveMQConnection) cf.createConnection();
        ActiveMQConnection conn2 = null;
        try {
            // Create a connection with a consumer
            conn1.start();
            TransportConnection conn1Tc = findTransportConnection(conn1);

            // Create a second connection and grab its state
            conn2 = (ActiveMQConnection) cf.createConnection();
            conn2.start();
            TransportConnection conn2Tc = findTransportConnection(conn2);
            TransportConnectionState secondState = conn2Tc.lookupConnectionState(conn2.getConnectionInfo().getConnectionId());
            assertNotSame(conn1Tc, conn2Tc);

            // Try to add a session to connection 2 that uses connection 1's connection id
            SessionId conn1SessionId = new SessionId();
            conn1SessionId.setConnectionId(conn1Tc.getConnectionId());
            conn1SessionId.setValue(counter.incrementAndGet());
            SessionInfo conn1SessionInfo = new SessionInfo(conn1SessionId);

            // processAddSession should skip this because it doesn't match
            conn2.getTransport().request(conn1SessionInfo);
            // The second connection should not be tracking the session because it didn't match
            // and was skipped
            assertFalse(isTrackingSession(secondState, conn1SessionId));

            // Attempting to add a consumer using the wrong connection id should throw an exception
            ExceptionResponse response = (ExceptionResponse) conn2.getTransport().request(
                    new ConsumerInfo(conn1SessionInfo, counter.incrementAndGet()));
            assertTrue(response.getException() instanceof IllegalStateException);
            assertTrue(response.getException().getMessage().contains(
                    "Cannot add a consumer to a connection that had not been registered"));

            // Attempting to add a consumer using the wrong connection id should throw an exception
            response = (ExceptionResponse) conn2.getTransport().request(
                    new ProducerInfo(conn1SessionInfo, counter.incrementAndGet()));
            assertTrue(response.getException() instanceof IllegalStateException);
            assertTrue(response.getException().getMessage().contains(
                    "Cannot add a producer to a connection that had not been registered"));
        } finally {
            closeQuietly(conn2);
            closeQuietly(conn1);
        }
    }

    @Test
    public void testMismatchedConsumerAck() throws Exception {
        ActiveMQQueue queue = new ActiveMQQueue("test");

        ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(connectionURI);
        ActiveMQConnection conn1 = (ActiveMQConnection) cf.createConnection();
        ActiveMQConnection conn2 = null;
        try {
            conn1.start();
            Session session = conn1.createSession(false, Session.AUTO_ACKNOWLEDGE);
            // Create a consumer/producer on a test queue and send a single message
            ActiveMQMessageConsumer consumer = (ActiveMQMessageConsumer) session.createConsumer(queue);
            MessageProducer producer = session.createProducer(queue);
            ActiveMQMessage message = (ActiveMQMessage) session.createTextMessage("test");
            producer.send(message);
            ConsumerId conn1ConsumerId = consumer.getConsumerId();

            // create a second connection
            conn2 = (ActiveMQConnection) cf.createConnection();
            conn2.start();
            TransportConnection conn2Tc = findTransportConnection(conn2);
            TransportConnectionState secondState = conn2Tc.lookupConnectionState(conn2.getConnectionInfo().getConnectionId());

            // copy session id from connection 1 and attempt to add to connection 2
            SessionInfo sessionInfo = new SessionInfo(conn1ConsumerId.getParentId());
            conn2.getTransport().request(sessionInfo);
            // The second connection should not be tracking the session because it didn't match
            // and was skipped
            assertFalse(isTrackingSession(secondState, sessionInfo.getSessionId()));

            // copy consumer from connection 1 and try to add to connection 2
            ConsumerInfo ci = new ConsumerInfo(conn1ConsumerId);
            ci.setDestination(new ActiveMQQueue("test"));

            // This should throw an error
            ExceptionResponse response = (ExceptionResponse) conn2.getTransport().request(ci);
            assertTrue(response.getException() instanceof IllegalStateException);
            assertTrue(response.getException().getMessage().contains(
                    "Cannot add a consumer to a connection that had not been registered"));

            // Try to ack on connection 2 with a consumer 1 for connection 1
            // This should be ignored
            MessageAck ack = new MessageAck();
            ack.setConsumerId(conn1ConsumerId);
            ack.setDestination(new ActiveMQQueue("test"));
            ack.setAckType(org.apache.activemq.command.MessageAck.STANDARD_ACK_TYPE);
            ack.setMessageID(message.getMessageId());
            ack.setCommandId(counter.incrementAndGet());
            conn2.getTransport().request(ack);

            // Message should not be acked and still pending
            assertEquals(1, brokerService.getDestination(queue)
                    .getDestinationStatistics().getMessages().getCount());
        } finally {
            closeQuietly(conn2);
            closeQuietly(conn1);
        }
    }

    @Test
    public void testMismatchedConsumerControl() throws Exception {
        ActiveMQQueue queue = new ActiveMQQueue("test");

        ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(connectionURI);
        ActiveMQConnection conn1 = (ActiveMQConnection) cf.createConnection();
        ActiveMQConnection conn2 = null;
        try {
            conn1.start();
            Session session = conn1.createSession(false, Session.AUTO_ACKNOWLEDGE);
            // Create a consumer/producer on a test queue and send a single message
            ActiveMQMessageConsumer consumer = (ActiveMQMessageConsumer) session.createConsumer(queue);
            MessageProducer producer = session.createProducer(queue);
            ActiveMQMessage message = (ActiveMQMessage) session.createTextMessage("test");
            producer.send(message);
            ConsumerId conn1ConsumerId = consumer.getConsumerId();

            // create a second connection
            conn2 = (ActiveMQConnection) cf.createConnection();
            conn2.start();
            TransportConnection conn2Tc = findTransportConnection(conn2);
            TransportConnectionState secondState = conn2Tc.lookupConnectionState(conn2.getConnectionInfo().getConnectionId());

            // copy session id from connection 1 and attempt to add to connection 2
            SessionInfo sessionInfo = new SessionInfo(conn1ConsumerId.getParentId());
            conn2.getTransport().request(sessionInfo);
            // The second connection should not be tracking the session because it didn't match
            // and was skipped
            assertFalse(isTrackingSession(secondState, sessionInfo.getSessionId()));

            ConsumerControl control = new ConsumerControl();
            control.setConsumerId(conn1ConsumerId);
            control.setDestination(queue);

            // This should throw an error
            ExceptionResponse response = (ExceptionResponse) conn2.getTransport().request(control);
            assertTrue(response.getException() instanceof IllegalStateException);
            assertTrue(response.getException().getMessage().contains(
                    "Cannot process ConsumerControl for a consumer that had not been registered"));

        } finally {
            closeQuietly(conn2);
            closeQuietly(conn1);
        }
    }

    @Test
    public void testMismatchedSend() throws Exception {
        ActiveMQQueue queue = new ActiveMQQueue("test");

        ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(connectionURI);
        ActiveMQConnection conn1 = (ActiveMQConnection) cf.createConnection();
        ActiveMQConnection conn2 = null;
        try {
            conn1.start();
            ActiveMQSession session = (ActiveMQSession) conn1.createSession(false, Session.AUTO_ACKNOWLEDGE);
            ActiveMQMessage message = (ActiveMQMessage) session.createTextMessage("test");

            // create a second connection
            conn2 = (ActiveMQConnection) cf.createConnection();
            conn2.start();

            // Create a session/producer id that use connection 1's ID info and set on message
            SessionId conn1SessionId = new SessionId();
            conn1SessionId.setConnectionId(conn1.getConnectionInfo().getConnectionId().toString());
            conn1SessionId.setValue(counter.incrementAndGet());
            message.setProducerId(new ProducerId(conn1SessionId, counter.incrementAndGet()));

            // This should throw an error because we are trying to send a message on a transport
            // for connection 2 but the message contains a producer id for connection 1
            ExceptionResponse response = (ExceptionResponse) conn2.getTransport().request(message);
            assertTrue(response.getException() instanceof IllegalStateException);
            assertTrue(response.getException().getMessage().contains(
                    "Cannot lookup a producer from a connection that had not been registered"));
        } finally {
            closeQuietly(conn2);
            closeQuietly(conn1);
        }
    }

    @Test
    public void testMismatchedConsumerTempDestination() throws Exception {
        ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(connectionURI);
        ActiveMQConnection conn1 = (ActiveMQConnection) cf.createConnection();
        ActiveMQConnection conn2 = null;
        try {
            conn1.start();
            Session session = conn1.createSession(false, Session.AUTO_ACKNOWLEDGE);
            // Connection 1 owns a temp queue holding a pending message
            ActiveMQTempQueue tempQueue = (ActiveMQTempQueue) session.createTemporaryQueue();
            MessageProducer producer = session.createProducer(tempQueue);
            producer.send(session.createTextMessage("test"));
            ConnectionId conn1ConnectionId = conn1.getConnectionInfo().getConnectionId();

            // create a second connection
            conn2 = (ActiveMQConnection) cf.createConnection();
            conn2.start();

            // Forge a session and consumer on connection 2 that carry connection 1's id, which
            // is what the temp destination ownership check compares against
            SessionInfo forgedSession = new SessionInfo(
                    new SessionId(conn1ConnectionId, counter.incrementAndGet()));
            conn2.getTransport().request(forgedSession);
            ConsumerInfo forgedConsumer = new ConsumerInfo(
                    new ConsumerId(forgedSession.getSessionId(), counter.incrementAndGet()));
            forgedConsumer.setDestination(tempQueue);
            forgedConsumer.setPrefetchSize(10);

            // This should throw an error, the consumer is not bound to connection 2
            Object response = conn2.getTransport().request(forgedConsumer);
            assertTrue("Forged consumer on another connection's temp queue must be rejected",
                    response instanceof ExceptionResponse);
            assertTrue(((ExceptionResponse) response).getException() instanceof IllegalStateException);
            assertTrue(((ExceptionResponse) response).getException().getMessage().contains(
                    "Cannot add a consumer to a connection that had not been registered"));

            // Nothing subscribed to the temp queue and the message was not handed to connection 2
            Destination dest = brokerService.getDestination(tempQueue);
            assertEquals(0, dest.getConsumers().size());
            assertEquals(1, dest.getDestinationStatistics().getMessages().getCount());
        } finally {
            closeQuietly(conn2);
            closeQuietly(conn1);
        }
    }

    @Test
    public void testMismatchedRemoveConsumer() throws Exception {
        ActiveMQQueue queue = new ActiveMQQueue("test");

        ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(connectionURI);
        ActiveMQConnection conn1 = (ActiveMQConnection) cf.createConnection();
        ActiveMQConnection conn2 = null;
        try {
            conn1.start();
            Session session = conn1.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageConsumer consumer = session.createConsumer(queue);
            ConsumerId conn1ConsumerId = ((ActiveMQMessageConsumer) consumer).getConsumerId();
            assertEquals(1, brokerService.getDestination(queue).getConsumers().size());

            // create a second connection
            conn2 = (ActiveMQConnection) cf.createConnection();
            conn2.start();

            // Try to register connection 1's session and consumer ids on connection 2
            conn2.getTransport().request(new SessionInfo(conn1ConsumerId.getParentId()));
            ConsumerInfo duplicate = new ConsumerInfo(conn1ConsumerId);
            duplicate.setDestination(queue);
            Object response = conn2.getTransport().request(duplicate);
            assertTrue("Duplicate registration of another connection's consumer must be rejected",
                    response instanceof ExceptionResponse);
            assertTrue(((ExceptionResponse) response).getException().getMessage().contains(
                    "Cannot add a consumer to a connection that had not been registered"));

            // Try to remove connection 1's consumer using connection 2
            response = conn2.getTransport().request(new RemoveInfo(conn1ConsumerId));
            assertTrue("Removing another connection's consumer must be rejected",
                    response instanceof ExceptionResponse);
            assertTrue(((ExceptionResponse) response).getException() instanceof IllegalStateException);
            assertTrue(((ExceptionResponse) response).getException().getMessage().contains(
                    "Cannot remove a consumer from a connection that had not been registered"));

            // Disconnecting connection 2 must not tear down connection 1's subscription
            conn2.close();
            conn2 = null;

            assertEquals(1, brokerService.getDestination(queue).getConsumers().size());
            MessageProducer producer = session.createProducer(queue);
            producer.send(session.createTextMessage("test"));
            assertNotNull("Consumer on connection 1 should still receive messages", consumer.receive(5000));
        } finally {
            closeQuietly(conn2);
            closeQuietly(conn1);
        }
    }

    protected BrokerService createBroker() throws Exception {
        BrokerService broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        connector = broker.addConnector("tcp://0.0.0.0:0");
        connectionURI = connector.getPublishableConnectURI();
        return broker;
    }

    public void startBroker() throws Exception {
        brokerService = createBroker();
        brokerService.start();
        brokerService.waitUntilStarted();
    }

    private TransportConnection findTransportConnection(ActiveMQConnection connection) {
        for (TransportConnection tc : connector.getConnections()) {
            if (tc.lookupConnectionState(connection.getConnectionInfo().getConnectionId()) != null) {
                return tc;
            }
        }
        throw new IllegalStateException("No TransportConnection found for "
                + connection.getConnectionInfo().getConnectionId());
    }

    private static boolean isTrackingSession(TransportConnectionState state, SessionId sessionId) {
        for (SessionState ss : state.getSessionStates()) {
            if (ss.getInfo().getSessionId().equals(sessionId)) {
                return true;
            }
        }
        return false;
    }

    private static void closeQuietly(ActiveMQConnection connection) {
        if (connection != null) {
            try {
                connection.close();
            } catch (Exception e) {
                LOG.debug("Failed to close connection", e);
            }
        }
    }
}
