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
import java.io.InputStream;

import java.lang.reflect.Field;
import java.lang.reflect.Proxy;

import java.net.ServerSocket;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.*;
import static org.junit.Assert.*;

import org.cojen.tupl.TestUtils;

/**
 * Regression tests for the Controller class. Each test runs against a group which has a
 * single member, which is always the leader.
 *
 * @author Claude
 */
public class ControllerTest {
    public static void main(String[] args) throws Exception {
        org.junit.runner.JUnitCore.main(ControllerTest.class.getName());
    }

    // Generous, because a healthy call returns in milliseconds. Only a wedged call waits this
    // long.
    private static final long HANG_TIMEOUT_SECONDS = 10;

    private Controller mController;

    // Set when the Controller's latch is stuck, in which case close would hang too.
    private volatile boolean mWedged;

    @Before
    public void setup() throws Exception {
        ServerSocket socket = TestUtils.newServerSocket();

        var config = new ReplicatorConfig()
            .baseFile(TestUtils.newTempBaseFile(getClass()))
            .groupToken(1)
            .localSocket(socket);

        mController = (Controller) StreamReplicator.open(config);
        mController.start();

        // Wait to become the leader. When leading, a non-following reader isn't available.
        for (int trial=0; trial<100; trial++) {
            Thread.sleep(100);
            StreamReplicator.Reader reader = mController.newReader(0, false);
            if (reader == null) {
                return;
            }
            reader.close();
        }

        throw new AssertionError("No leader");
    }

    @After
    public void teardown() throws Exception {
        if (mController != null && !mWedged) {
            mController.close();
        }

        TestUtils.deleteTempFiles(getClass());
    }

    /**
     * When the commit position stalls, the leader marks its writer as stalled and expects the
     * writer to finish the step down. If a higher term shows up before that happens, the
     * Controller must step down itself instead of waiting on a latch that it already holds.
     */
    @Test
    public void stalledWriterStepDown() throws Exception {
        StreamReplicator.Writer writer = mController.newWriter();
        assertNotNull(writer);

        // This is what doAffirmLeadership does when the commit position is stalled.
        assertTrue(((Controller.ReplWriter) writer).deactivateStalled("test"));

        stepDown(writer.term() + 1);

        // The writer must be fully deactivated.
        assertEquals(-1, writer.write(new byte[] {1}));

        writer.close();
    }

    /**
     * Same as the stalledWriterStepDown test, but for the explicit failover case.
     */
    @Test
    public void explicitFailoverWriterStepDown() throws Exception {
        StreamReplicator.Writer writer = mController.newWriter();
        assertNotNull(writer);

        // This is what an explicit failover does when a writer exists.
        assertTrue(((Controller.ReplWriter) writer).deactivateExplicit());

        stepDown(writer.term() + 1);

        assertEquals(-1, writer.write(new byte[] {1}));

        writer.close();
    }

    /**
     * Control case: a normal step down without any deactivation in progress.
     */
    @Test
    public void plainWriterStepDown() throws Exception {
        StreamReplicator.Writer writer = mController.newWriter();
        assertNotNull(writer);

        stepDown(writer.term() + 1);

        assertEquals(-1, writer.write(new byte[] {1}));

        writer.close();
    }

    /**
     * A reply from a member which has a higher term forces the local leader to become a
     * follower. This happens with the Controller's exclusive latch held.
     */
    private void stepDown(long higherTerm) throws Exception {
        callWithTimeout("writeDataReply", () -> mController.writeDataReply(null, higherTerm, 0));
    }

    /**
     * Calls to syncCommit are supposed to be retried every 100ms until the timeout expires,
     * because the remote calls can fail and are never retried by the channel itself.
     */
    @Test
    public void syncCommitRetries() throws Exception {
        StreamReplicator.Writer writer = mController.newWriter();
        assertNotNull(writer);

        assertTrue(writer.write(new byte[] {1, 2, 3, 4}) > 0);
        long position = writer.position();
        assertEquals(position, writer.waitForCommit(position, 5_000_000_000L));

        // Replace the candidate channels with one which never replies, in order to pretend
        // that a peer exists but isn't responding.

        final var requests = new AtomicInteger();

        var silent = (Channel) Proxy.newProxyInstance
            (Channel.class.getClassLoader(), new Class[] {Channel.class}, (proxy, method, args) -> {
                switch (method.getName()) {
                case "syncCommit":
                    requests.incrementAndGet();
                    return true;
                case "isConnected":
                    return true;
                default:
                    Class<?> type = method.getReturnType();
                    if (type == boolean.class) {
                        return false;
                    } else if (type == int.class) {
                        return 0;
                    } else if (type == long.class) {
                        return 0L;
                    }
                    return null;
                }
            });

        Field field = Controller.class.getDeclaredField("mCandidateChannels");
        field.setAccessible(true);
        Object original = field.get(mController);
        field.set(mController, new Channel[] {silent});

        try {
            // Should fail to become durable, because the peer never replies.
            long start = System.nanoTime();
            assertFalse(mController.syncCommit(position, 1_000_000_000L));
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            assertTrue("Returned early: " + elapsedMillis, elapsedMillis >= 900);

            // Expect about 10 requests, one per 100ms. Without any retries there's just one.
            int count = requests.get();
            assertTrue("Too few requests: " + count, count >= 5);
        } finally {
            field.set(mController, original);
        }
    }

    private void callWithTimeout(String name, Callback callback) throws Exception {
        callWithTimeout(name, callback, true);
    }

    /**
     * @param permanent true if a timeout means that the Controller can never recover, in
     * which case it's not closed later
     */
    private void callWithTimeout(String name, Callback callback, boolean permanent)
        throws Exception
    {
        var task = new FutureTask<Void>(() -> {
            callback.run();
            return null;
        });

        var thread = new Thread(task, name);
        thread.setDaemon(true);
        thread.start();

        try {
            task.get(HANG_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            if (permanent) {
                mWedged = true;
            }
            fail(name + " didn't return after " + HANG_TIMEOUT_SECONDS + " seconds. " +
                 "The Controller latch is likely held by a stuck call.");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception ex) {
                throw ex;
            }
            throw e;
        }
    }

    @FunctionalInterface
    private static interface Callback {
        void run() throws Exception;
    }
}
