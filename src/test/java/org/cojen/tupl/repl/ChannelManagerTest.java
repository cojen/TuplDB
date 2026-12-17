/*
 *  Copyright (C) 2026 Cojen.org
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU Affero General Public License as
 *  published by the Free Software Foundation, either version 3 of the
 *  License, or (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU Affero General Public License for more details.
 *
 *  You should have received a copy of the GNU Affero General Public License
 *  along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package org.cojen.tupl.repl;

import java.io.IOException;

import java.lang.reflect.Proxy;

import java.net.ServerSocket;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicReference;

import org.junit.*;
import static org.junit.Assert.*;

import org.cojen.tupl.TestUtils;

import org.cojen.tupl.core.Scheduler;

import org.cojen.tupl.io.Utils;

/**
 * Tests for the ChannelManager class, using real sockets.
 *
 * @author Claude
 */
public class ChannelManagerTest {
    public static void main(String[] args) throws Exception {
        org.junit.runner.JUnitCore.main(ChannelManagerTest.class.getName());
    }

    private Scheduler mScheduler;
    private ChannelManager mSender, mReceiver;
    private CountDownLatch mResume;

    @Before
    public void setup() throws Exception {
        mScheduler = new Scheduler("ChannelManagerTest", true);
        mResume = new CountDownLatch(1);
    }

    @After
    public void teardown() throws Exception {
        // Let the stalled receiver go, in case the test failed before doing so.
        mResume.countDown();

        if (mSender != null) {
            mSender.stop();
        }
        if (mReceiver != null) {
            mReceiver.stop();
        }

        mScheduler.shutdown();
    }

    /**
     * The group file is written to the channel while its latch is held, and the write blocks
     * when the receiver stops reading. The write check task must close the socket in that
     * case, just as it does for any other command, or else the channel is stuck forever.
     */
    @Test
    public void stalledGroupFileWrite() throws Exception {
        ServerSocket senderSocket = TestUtils.newServerSocket();
        ServerSocket receiverSocket = TestUtils.newServerSocket();

        mSender = newManager(1, senderSocket);
        mReceiver = newManager(2, receiverSocket);

        // The receiver never reads the group file. Instead, it just blocks.
        var stalled = new CountDownLatch(1);
        Channel receiverServer = newServer(stalled, mResume);
        Channel senderServer = newServer(null, null);

        mSender.start(senderServer);
        mReceiver.start(receiverServer);

        // Each side must know about the other, or else the connection is rejected.
        mReceiver.connect(new Peer(1, senderSocket.getLocalSocketAddress(), Role.NORMAL),
                          receiverServer);
        Channel toReceiver = mSender.connect
            (new Peer(2, receiverSocket.getLocalSocketAddress(), Role.NORMAL), senderServer);

        toReceiver.waitForConnection(10_000);
        assertTrue(toReceiver.isConnected());

        var result = new AtomicReference<Object>();

        var writer = new Thread(() -> {
            try {
                // Much larger than any socket buffer.
                result.set(toReceiver.groupFileReply(null, null, out -> {
                    var chunk = new byte[64 * 1024];
                    try {
                        for (int i=0; i<1024; i++) {
                            out.write(chunk);
                        }
                    } catch (IOException e) {
                        Utils.rethrow(e);
                    }
                }));
            } catch (Throwable e) {
                result.set(e);
            }
        }, "groupFileReply");

        writer.setDaemon(true);
        writer.start();

        // Wait for the receiver to become stuck in its handler.
        assertTrue("Receiver didn't get the command", stalled.await(10, TimeUnit.SECONDS));

        // The write check task should kill the stuck write, which makes the call fail.
        writer.join(15_000);
        assertFalse("Stuck write wasn't terminated", writer.isAlive());
        assertEquals(Boolean.FALSE, result.get());
    }

    private ChannelManager newManager(long memberId, ServerSocket socket) {
        var manager = new ChannelManager(null, mScheduler, 1, 1, 0, false, e -> {
            e.printStackTrace();
        });
        manager.setLocalMemberId(memberId, socket);
        return manager;
    }

    /**
     * Returns a Channel which does nothing, except block when a group file is received.
     *
     * @param received optional; counted down when a group file is received
     * @param resume optional; when a group file is received, wait for this before returning
     */
    private static Channel newServer(CountDownLatch received, CountDownLatch resume) {
        return (Channel) Proxy.newProxyInstance
            (Channel.class.getClassLoader(), new Class[] {Channel.class}, (proxy, method, args) -> {
                if (method.getName().equals("groupFileReply") && received != null) {
                    received.countDown();
                    resume.await();
                    return true;
                }

                Class<?> type = method.getReturnType();

                if (type == boolean.class) {
                    return true;
                } else if (type == int.class) {
                    return 0;
                } else if (type == long.class) {
                    return 0L;
                }
                return null;
            });
    }
}
