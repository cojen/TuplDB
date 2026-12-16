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

import java.io.File;
import java.io.InterruptedIOException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.*;
import static org.junit.Assert.*;

import org.cojen.tupl.util.Worker;

import org.cojen.tupl.TestUtils;

/**
 * Regression tests for FileTermLog.
 *
 * @author Claude
 */
public class FileTermLogRegressionTest {
    public static void main(String[] args) throws Exception {
        org.junit.runner.JUnitCore.main(FileTermLogRegressionTest.class.getName());
    }

    @Before
    public void setup() throws Exception {
        TestUtils.assertNativeAccessEnabled();
        mBase = TestUtils.newTempBaseFile(getClass());
        mWorker = Worker.make(1, 15, TimeUnit.SECONDS, null);
        mCaches = new FileTermLog.Caches();
    }

    @After
    public void teardown() throws Exception {
        for (int i = mLogs.size(); --i >= 0; ) {
            mLogs.get(i).close();
        }
        mLogs.clear();

        TestUtils.deleteTempFiles(getClass());

        if (mWorker != null) {
            mWorker.join(true);
        }
    }

    private File mBase;
    private Worker mWorker;
    private FileTermLog.Caches mCaches;
    private final List<TermLog> mLogs = new ArrayList<>();

    private TermLog openTerm(File base, long commitPosition, long highestPosition,
                             List<String> segmentFileNames)
        throws Exception
    {
        TermLog log = FileTermLog.openTerm
            (mCaches, mWorker, base, 0, 1, 0, commitPosition, highestPosition, segmentFileNames);
        mLogs.add(log);
        return log;
    }

    // A waiter which was woken up by closing a reader or writer must not remain in the queue
    // of commit tasks. Waiters are reused by thread, and they're ordered by a mutable
    // position field. If a stale waiter remains enqueued when it's reused, the ordering of
    // the queue is corrupted, and other waiters can then miss their notification.

    @Test
    public void waiterNotifiedAfterOtherWaiterWasClosed() throws Exception {
        TermLog log = openTerm(mBase, 0, 0, null);

        // Write some data, but don't commit any of it yet.
        LogWriter writer = log.openWriter(0);
        writer.write(new byte[200]);
        writer.release();

        var reader1Ref = new AtomicReference<LogReader>();
        var woken = new CountDownLatch(1);
        var waitAgain = new CountDownLatch(1);

        // This thread waits, is woken by closing its reader, and then waits again.
        var thread1 = new Thread(() -> {
            try {
                LogReader reader1 = log.openReader(0);
                reader1Ref.set(reader1);
                reader1.waitForCommit(10, -1);
                woken.countDown();
                waitAgain.await();
                LogReader reader3 = log.openReader(0);
                reader3.waitForCommit(100, TimeUnit.SECONDS.toNanos(20));
            } catch (Throwable e) {
                e.printStackTrace();
            }
        });
        thread1.setDaemon(true);
        thread1.start();

        awaitBlockedInWait(thread1);
        reader1Ref.get().close();
        assertTrue(woken.await(10, TimeUnit.SECONDS));

        // This thread has an ordinary wait, which must be notified at commit position 60.
        var result2 = new AtomicLong(Long.MIN_VALUE);
        var thread2 = new Thread(() -> {
            try {
                LogReader reader2 = log.openReader(0);
                result2.set(reader2.waitForCommit(50, TimeUnit.SECONDS.toNanos(5)));
            } catch (Throwable e) {
                e.printStackTrace();
            }
        });
        thread2.setDaemon(true);
        thread2.start();

        awaitBlockedInWait(thread2);

        // The first thread now reuses its waiter, with a higher position.
        waitAgain.countDown();
        awaitBlockedInWait(thread1);

        log.commit(60);

        thread2.join(10_000);
        assertFalse(thread2.isAlive());

        // Used to time out (-2) without ever being notified.
        assertEquals(60, result2.get());
    }

    @Test
    public void waiterNotifiedAfterOtherWaiterWasInterrupted() throws Exception {
        // Same scenario, but for a waiter which stopped waiting by being interrupted.
        TermLog log = openTerm(mBase, 0, 0, null);

        LogWriter writer = log.openWriter(0);
        writer.write(new byte[200]);
        writer.release();

        var interrupted = new CountDownLatch(1);
        var waitAgain = new CountDownLatch(1);

        var thread1 = new Thread(() -> {
            try {
                try {
                    log.openReader(0).waitForCommit(10, -1);
                } catch (InterruptedIOException e) {
                    interrupted.countDown();
                }
                waitAgain.await();
                log.openReader(0).waitForCommit(100, TimeUnit.SECONDS.toNanos(20));
            } catch (Throwable e) {
                e.printStackTrace();
            }
        });
        thread1.setDaemon(true);
        thread1.start();

        awaitBlockedInWait(thread1);
        thread1.interrupt();
        assertTrue(interrupted.await(10, TimeUnit.SECONDS));

        var result2 = new AtomicLong(Long.MIN_VALUE);
        var thread2 = new Thread(() -> {
            try {
                result2.set(log.openReader(0).waitForCommit(50, TimeUnit.SECONDS.toNanos(5)));
            } catch (Throwable e) {
                e.printStackTrace();
            }
        });
        thread2.setDaemon(true);
        thread2.start();
        awaitBlockedInWait(thread2);

        waitAgain.countDown();
        awaitBlockedInWait(thread1);

        log.commit(60);

        thread2.join(10_000);
        assertFalse(thread2.isAlive());
        assertEquals(60, result2.get());
    }

    /**
     * Waits until the thread is parked inside of a waitForCommit method.
     */
    private static void awaitBlockedInWait(Thread t) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (true) {
            Thread.State state = t.getState();
            if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING) {
                for (StackTraceElement e : t.getStackTrace()) {
                    if (e.getMethodName().equals("waitForCommit")) {
                        return;
                    }
                }
            }
            if (System.nanoTime() - end > 0) {
                fail("Thread isn't waiting: " + state + " " + Arrays.toString(t.getStackTrace()));
            }
            Thread.sleep(1);
        }
    }

    // The base file name isn't a regular expression. Segment files are found in two ways, and
    // both must be tested: discovery by openTerm, and a list of names provided by the caller.
    // The list is also matched by the FileTermLog constructor.

    @Test
    public void discoverSegmentsWithRegexCharacters() throws Exception {
        for (String suffix : new String[] {"+1", "(1)", "[1]", "{1}", "$", "^x", "(a)+"}) {
            segmentsWithRegexCharacters(suffix, false);
        }
    }

    @Test
    public void listedSegmentsWithRegexCharacters() throws Exception {
        for (String suffix : new String[] {"+1", "(1)", "[1]", "{1}", "$", "^x", "(a)+"}) {
            segmentsWithRegexCharacters(suffix, true);
        }
    }

    private void segmentsWithRegexCharacters(String suffix, boolean provideNames)
        throws Exception
    {
        File base = new File(mBase.getParentFile(), mBase.getName() + suffix);

        TermLog log = openTerm(base, 0, 0, null);

        var data = new byte[100];
        new Random(suffix.hashCode()).nextBytes(data);

        LogWriter writer = log.openWriter(0);
        writer.write(data);
        writer.release();

        var info = new LogInfo();
        log.captureHighest(info);
        assertEquals(suffix, 100, info.mHighestPosition);

        log.sync();
        log.close();

        List<String> names = null;

        if (provideNames) {
            names = new ArrayList<>();
            String prefix = base.getName() + ".";
            for (String name : base.getParentFile().list()) {
                if (name.startsWith(prefix)) {
                    names.add(name);
                }
            }
            assertFalse(suffix, names.isEmpty());
        }

        // Used to fail with "Missing start segment".
        log = openTerm(base, 100, 100, names);

        var buf = new byte[100];
        log.openReader(0).readFully(buf, 0, buf.length);
        assertArrayEquals(suffix, data, buf);
    }
}
