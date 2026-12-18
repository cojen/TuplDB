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

    /**
     * When writing fails or the log writer is finished, the ReplWriter completes a pending
     * failover or step down. That requires the Controller latch, and so the writer's monitor
     * must not be held at the time. Other threads call synchronized writer methods while
     * holding the latch (see doAffirmLeadership), and so waiting for the latch with the
     * monitor held is a lock order inversion, and it deadlocks.
     */
    @Test
    public void stalledWriteFinishedLockOrder() throws Exception {
        lockOrder(false, false);
    }

    @Test
    public void stalledWriteFailedLockOrder() throws Exception {
        lockOrder(false, true);
    }

    @Test
    public void explicitWriteFinishedLockOrder() throws Exception {
        lockOrder(true, false);
    }

    @Test
    public void explicitWriteFailedLockOrder() throws Exception {
        lockOrder(true, true);
    }

    /**
     * @param explicit true to deactivate for an explicit failover, false for stalled
     * @param failing true if the underlying log write throws an exception, false if it
     * reports that the log writer is finished
     */
    private void lockOrder(boolean explicit, boolean failing) throws Exception {
        var failure = new IOException("Test failure");

        // The writer isn't the Controller's writer, which isolates the locking behavior. The
        // follow-up actions acquire the latch and then do nothing when the writer is unknown.
        var writer = mController.new ReplWriter
            (new FailingLogWriter(failing ? failure : null), new Channel[0], false, null);

        assertTrue(explicit ? writer.deactivateExplicit() : writer.deactivateStalled("test"));

        var writeResult = new AtomicReference<Object>();

        var writeThread = new Thread(() -> {
            try {
                writeResult.set(writer.write(null, new byte[1], 0, 1, 0));
            } catch (Throwable e) {
                writeResult.set(e);
            }
        }, "write");

        var latchHeld = new CountDownLatch(1);
        var controllerFailure = new AtomicReference<Throwable>();

        // This thread acts like the Controller, which calls the synchronized methods of the
        // writer with the latch held.
        var controllerThread = new Thread(() -> {
            mController.acquireExclusive();
            try {
                latchHeld.countDown();

                // Wait for the writer to reach the latch, which is held. It's blocked there.
                if (!awaitBlockedOnLatch(writeThread, 10_000)) {
                    controllerFailure.set(new AssertionError
                                          ("Writer never blocked on the Controller latch"));
                    return;
                }

                // Called by doFailover and doAffirmLeadership, respectively.
                if (explicit) {
                    writer.deactivateExplicit();
                } else {
                    writer.deactivateStalled("again");
                }
            } catch (Throwable e) {
                controllerFailure.set(e);
            } finally {
                mController.releaseExclusive();
            }
        }, "controller");

        writeThread.setDaemon(true);
        controllerThread.setDaemon(true);

        controllerThread.start();
        assertTrue(latchHeld.await(10, TimeUnit.SECONDS));
        writeThread.start();

        writeThread.join(HANG_TIMEOUT_SECONDS * 1000);
        controllerThread.join(HANG_TIMEOUT_SECONDS * 1000);

        if (writeThread.isAlive() || controllerThread.isAlive()) {
            mWedged = true;
            fail("Deadlock: writer alive=" + writeThread.isAlive() +
                 ", controller alive=" + controllerThread.isAlive());
        }

        assertNull(String.valueOf(controllerFailure.get()), controllerFailure.get());

        if (failing) {
            // The original exception must be propagated, and recorded.
            assertSame(failure, writeResult.get());
            assertSame(failure, writer.mException);
        } else {
            assertEquals(-1, writeResult.get());
        }

        // Fully deactivated now.
        assertEquals(-1, writer.write(null, new byte[1], 0, 1, 0));
    }

    /**
     * Returns true when the given thread is parked waiting to acquire a latch.
     */
    private static boolean awaitBlockedOnLatch(Thread t, long timeoutMillis)
        throws InterruptedException
    {
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);

        while (System.nanoTime() < end) {
            Thread.State state = t.getState();
            if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING) {
                for (StackTraceElement e : t.getStackTrace()) {
                    if (e.getClassName().equals("org.cojen.tupl.util.Latch")) {
                        return true;
                    }
                }
            }
            Thread.sleep(1);
        }

        return false;
    }

    /**
     * Moving the follow-up actions out of the monitor must not drop them. When a write fails
     * after the writer was marked as stalled, the leader must still step down.
     */
    @Test
    public void stalledWriteFailureStillStepsDown() throws Exception {
        StreamReplicator.Writer writer = mController.newWriter();
        assertNotNull(writer);
        long term = writer.term();

        assertTrue(((Controller.ReplWriter) writer).deactivateStalled("test"));

        // Fails inside the log writer, because the data is null.
        try {
            writer.write(null, null, 0, 1, 0);
            fail("Write should have failed");
        } catch (IOException | RuntimeException e) {
            // Expected.
        }

        // Stepping down happens before the write call returns.
        writer.close();

        // The group only has one member, which becomes the leader again in a later term.
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        StreamReplicator.Writer writer2;
        while ((writer2 = mController.newWriter()) == null) {
            assertTrue("Never became leader again", System.nanoTime() < end);
            Thread.sleep(50);
        }

        try {
            assertTrue("Leader didn't step down: " + writer2.term(), writer2.term() > term);
        } finally {
            writer2.close();
        }
    }

    /**
     * Log writer which fails every write, either by throwing or by returning -1.
     */
    private static class FailingLogWriter extends LogWriter {
        private final IOException mFailure;

        FailingLogWriter(IOException failure) {
            mFailure = failure;
        }

        @Override
        public int write(byte[] prefix, byte[] data, int offset, int length,
                         long highestPosition)
            throws IOException
        {
            if (mFailure != null) {
                throw mFailure;
            }
            return -1;
        }

        @Override public long prevTerm() { return 0; }
        @Override public long term() { return 0; }
        @Override public long termStartPosition() { return 0; }
        @Override public long termEndPosition() { return Long.MAX_VALUE; }
        @Override public long position() { return 0; }
        @Override public long commitPosition() { return 0; }
        @Override public void addCommitListener(java.util.function.LongConsumer listener) { }
        @Override public void uponCommit(long position, java.util.function.LongConsumer task) { }
        @Override public long waitForCommit(long position, long nanosTimeout) { return 0; }
        @Override public long waitForEndCommit(long nanosTimeout) { return 0; }
        @Override public void uponCommit(CommitCallback task) { }
        @Override public void release() { }
        @Override public void close() { }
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
