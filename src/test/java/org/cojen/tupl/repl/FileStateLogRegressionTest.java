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
import java.io.IOException;

import java.lang.reflect.Field;

import java.nio.channels.FileChannel;

import java.nio.file.Files;

import java.util.ArrayList;
import java.util.List;

import org.junit.*;
import static org.junit.Assert.*;

import org.cojen.tupl.TestUtils;

/**
 * Regression tests for FileStateLog.
 *
 * @author Claude
 */
public class FileStateLogRegressionTest {
    public static void main(String[] args) throws Exception {
        org.junit.runner.JUnitCore.main(FileStateLogRegressionTest.class.getName());
    }

    @After
    public void teardown() throws Exception {
        for (int i = mLogs.size(); --i >= 0; ) {
            mLogs.get(i).close();
        }
        mLogs.clear();

        TestUtils.deleteTempFiles(getClass());
    }

    private final List<FileStateLog> mLogs = new ArrayList<>();

    private FileStateLog open(File base) throws IOException {
        FileStateLog log = FileStateLog.open(base);
        mLogs.add(log);
        return log;
    }

    /**
     * Makes all subsequent metadata writes fail, as a failing disk would, but without closing
     * the log itself.
     */
    private static void breakMetadataFile(FileStateLog log) throws Exception {
        Field field = FileStateLog.class.getDeclaredField("mMetadataFile");
        field.setAccessible(true);
        ((FileChannel) field.get(log)).close();
    }

    // Terms and votes must not be reported as granted when they weren't made durable.

    @Test
    public void failedVoteIsNotGranted() throws Exception {
        File base = TestUtils.newTempBaseFile(getClass());
        FileStateLog log = open(base);
        assertEquals(3, log.checkCurrentTerm(3));

        breakMetadataFile(log);

        try {
            log.checkCandidate(5);
            fail();
        } catch (IOException e) {
            // Expected, because the vote couldn't be persisted.
        }

        // Retrying must not claim that the vote was granted. Either failing again or
        // returning false is acceptable.
        try {
            assertFalse(log.checkCandidate(5));
        } catch (IOException e) {
            // Also fine.
        }

        // After a restart, nobody has a durable vote for this term, so it's still available.
        FileStateLog log2 = open(base);
        assertEquals(3, log2.checkCurrentTerm(0));
        assertTrue(log2.checkCandidate(7));
    }

    @Test
    public void failedTermCheckIsRolledBack() throws Exception {
        File base = TestUtils.newTempBaseFile(getClass());
        FileStateLog log = open(base);
        assertEquals(3, log.checkCurrentTerm(3));
        assertTrue(log.checkCandidate(5));

        breakMetadataFile(log);

        try {
            log.checkCurrentTerm(4);
            fail();
        } catch (IOException e) {
            // Expected.
        }

        // The term must not have advanced, and the existing vote must still be recorded.
        assertEquals(3, log.checkCurrentTerm(0));
        assertTrue(log.checkCandidate(5));
        assertFalse(log.checkCandidate(6));
    }

    @Test
    public void failedTermIncrementIsRolledBack() throws Exception {
        File base = TestUtils.newTempBaseFile(getClass());
        FileStateLog log = open(base);
        assertEquals(3, log.checkCurrentTerm(3));
        assertTrue(log.checkCandidate(5));

        breakMetadataFile(log);

        try {
            log.incrementCurrentTerm(1, 9);
            fail();
        } catch (IOException e) {
            // Expected.
        }

        assertEquals(3, log.checkCurrentTerm(0));
        assertTrue(log.checkCandidate(5));
        assertFalse(log.checkCandidate(9));
    }

    // truncateAll is called by Controller.restore. The log can already have data if a prior
    // restore attempt was interrupted.

    @Test
    public void truncateAllAfterReopen() throws Exception {
        truncateAllAfterReopen(false);
    }

    @Test
    public void truncateAllAfterReopenAfterCapture() throws Exception {
        // Capturing the highest term caches a reference to it.
        truncateAllAfterReopen(true);
    }

    private void truncateAllAfterReopen(boolean capture) throws Exception {
        File base = TestUtils.newTempBaseFile(getClass());

        FileStateLog log = open(base);
        log.checkCurrentTerm(1);
        LogWriter writer = log.openWriter(0, 1, 0);
        writer.write(new byte[100]);
        writer.release();
        log.commit(100);
        log.sync();
        log.commitDurable(100);
        log.close();

        // Reopening re-commits the durable position, which caches a reference to the term.
        log = open(base);

        if (capture) {
            log.captureHighest(new LogInfo());
        }

        log.truncateAll(1, 5, 10000);

        // Used to fail with an IllegalStateException when the capture was performed.
        log.sync();

        writer = log.openWriter(1, 5, 10000);
        writer.write(new byte[50]);
        writer.release();
        log.commit(10050);

        // The commit used to be applied to the discarded term, and so it never advanced.
        var info = new LogInfo();
        log.captureHighest(info);
        assertEquals(5, info.mTerm);
        assertEquals(10050, info.mHighestPosition);
        assertEquals(10050, info.mCommitPosition);
    }

    @Test
    public void reopenAfterTruncateAll() throws Exception {
        File base = TestUtils.newTempBaseFile(getClass());

        FileStateLog log = open(base);
        log.truncateAll(1, 5, 10000);
        log.close();

        // Used to fail with "Current term is lower than highest term".
        log = open(base);

        var info = new LogInfo();
        log.captureHighest(info);
        assertEquals(5, info.mTerm);
        assertEquals(10000, info.mHighestPosition);
        assertEquals(10000, info.mCommitPosition);

        // The current term must never be lower than the highest term.
        assertTrue(log.checkCurrentTerm(0) >= 5);
    }

    // The base file name isn't a regular expression.

    @Test
    public void baseNamesWithRegexCharacters() throws Exception {
        String[] suffixes = {"+1", "(1)", "[1]", "{1}", "$", "^x", "(a)+"};

        for (String suffix : suffixes) {
            File temp = TestUtils.newTempBaseFile(getClass());
            File base = new File(temp.getParentFile(), temp.getName() + suffix);

            FileStateLog log = open(base);
            log.checkCurrentTerm(1);
            LogWriter writer = log.openWriter(0, 1, 0);
            writer.write(new byte[100]);
            writer.release();
            log.commit(100);
            log.sync();
            log.commitDurable(100);
            log.close();

            log = open(base);

            // The data was in a segment file, which must be found again.
            assertTrue(suffix, log.isReadable(0));
            assertTrue(suffix, log.isReadable(99));

            var info = new LogInfo();
            log.captureHighest(info);
            assertEquals(suffix, 1, info.mTerm);
            assertEquals(suffix, 100, info.mHighestPosition);
        }
    }

    @Test
    public void unrelatedFilesAreNotDeleted() throws Exception {
        // The dot in the base name must not match any character, and files for other bases
        // must never be touched, even if they look like segment files for a higher term.
        File temp = TestUtils.newTempBaseFile(getClass());
        File base = new File(temp.getParentFile(), temp.getName() + ".repl");
        File other = new File(temp.getParentFile(), temp.getName() + "_repl.9.0");

        Files.write(other.toPath(), new byte[10]);

        FileStateLog log = open(base);
        log.close();

        assertTrue(other.exists());
        assertEquals(10, other.length());

        // Same check, when reopening.
        log = open(base);
        assertTrue(other.exists());
    }

    // A failure to open mustn't prevent a retry.

    @Test
    public void failedOpenReleasesFileLock() throws Exception {
        File base = TestUtils.newTempBaseFile(getClass());

        // Term zero is illegal, and it's detected after the metadata file has been locked.
        File bad = new File(base.getParentFile(), base.getName() + ".0.0");
        Files.write(bad.toPath(), new byte[0]);

        try {
            FileStateLog.open(base);
            fail();
        } catch (IOException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("Illegal term"));
        }

        assertTrue(bad.delete());

        // Used to fail with "Replicator is already open by current process".
        open(base);
    }
}
