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
 *  along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package org.cojen.tupl.repl;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;

import java.nio.charset.StandardCharsets;

import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.*;
import static org.junit.Assert.*;

/**
 * Tests for EncodingOutputStream, DecodingInputStream, OptionsEncoder, and OptionsDecoder.
 *
 * @author Claude
 */
public class EncodingStreamsTest {
    public static void main(String[] args) throws Exception {
        org.junit.runner.JUnitCore.main(EncodingStreamsTest.class.getName());
    }

    // Strings which exercise 1, 2, 3, and 4 byte UTF-8 sequences, including a surrogate pair.
    private static final String[] STRINGS = {
        "",
        "ascii",
        "caf\u00e9",                // 2-byte sequence
        "\u20ac\u20ac\u20ac",       // 3-byte sequences
        "\ud83d\ude00 emoji",       // 4-byte sequence (surrogate pair)
        "\u00e9",                   // non-ASCII only
        "x".repeat(500) + "\u00fc", // forces the buffer to grow
        "\u4e2d\u6587",             // CJK
    };

    @Test
    public void asciiRoundTrip() throws Exception {
        var out = new EncodingOutputStream();
        out.encodeStr("hello");
        out.encodeStr("world");

        var in = new DecodingInputStream(out.toByteArray());
        assertEquals("hello", in.decodeStr());
        assertEquals("world", in.decodeStr());
        assertEquals(0, in.available());
    }

    @Test
    public void nonAsciiRoundTrip() throws Exception {
        for (String str : STRINGS) {
            var out = new EncodingOutputStream();
            out.encodeStr(str);
            var in = new DecodingInputStream(out.toByteArray());
            assertEquals(str, in.decodeStr());
            assertEquals(0, in.available());
        }
    }

    @Test
    public void consecutiveStringsStayAligned() throws Exception {
        // If the length prefix is wrong, decoding of the strings which follow is corrupted,
        // so encode all of the strings back to back, and in more than one order.
        var out = new EncodingOutputStream(16);
        for (String str : STRINGS) {
            out.encodeStr(str);
        }
        for (int i = STRINGS.length; --i >= 0; ) {
            out.encodeStr(STRINGS[i]);
        }

        var in = new DecodingInputStream(out.toByteArray());
        for (String str : STRINGS) {
            assertEquals(str, in.decodeStr());
        }
        for (int i = STRINGS.length; --i >= 0; ) {
            assertEquals(STRINGS[i], in.decodeStr());
        }
        assertEquals(0, in.available());
    }

    @Test
    public void lengthPrefixIsUtf8ByteCount() throws Exception {
        // The encoded format specifies the length in bytes, not in chars.
        for (String str : STRINGS) {
            var out = new EncodingOutputStream();
            out.encodeStr(str);
            byte[] encoded = out.toByteArray();

            byte[] utf8 = str.getBytes(StandardCharsets.UTF_8);

            var in = new DecodingInputStream(encoded);
            assertEquals(utf8.length, in.decodeIntLE());
            assertEquals(4 + utf8.length, encoded.length);

            for (int i=0; i<utf8.length; i++) {
                assertEquals(utf8[i], encoded[4 + i]);
            }
        }
    }

    @Test
    public void stringAfterOtherData() throws Exception {
        // The length is patched in place, so the string must not be at the start of the
        // buffer, and surrounding values must be left untouched.
        var out = new EncodingOutputStream();
        out.encodeLongLE(0x1122334455667788L);
        out.encodeStr("caf\u00e9");
        out.encodeIntLE(0xcafebabe);

        var in = new DecodingInputStream(out.toByteArray());
        assertEquals(0x1122334455667788L, in.decodeLongLE());
        assertEquals("caf\u00e9", in.decodeStr());
        assertEquals(0xcafebabe, in.decodeIntLE());
        assertEquals(0, in.available());
    }

    @Test
    public void malformedSurrogates() throws Exception {
        // Unpaired surrogates cannot be encoded as UTF-8, and are replaced with '?' just like
        // String.getBytes does. The important part is that the length prefix is still correct
        // and that nothing leaks into the strings which follow. In particular, a trailing high
        // surrogate can be held back by a stream encoder until the next write.
        String[] malformed = {
            "a\ud83d",              // trailing high surrogate
            "\ud83d",               // only a high surrogate
            "\ud83dabc",            // high surrogate followed by a non-surrogate
            "abc\ude00def",         // lone low surrogate
            "\ude00\ud83d",        // reversed pair, ending with a high surrogate
            "caf\u00e9\ud83d",     // non-ASCII, then a trailing high surrogate
        };

        // Each is also followed by a well formed string, to detect leaked bytes.
        for (String str : malformed) {
            String expected = new String(str.getBytes(StandardCharsets.UTF_8),
                                         StandardCharsets.UTF_8);
            String following = "next\u00e9";

            var out = new EncodingOutputStream();
            out.encodeStr(str);
            out.encodeStr(following);
            byte[] encoded = out.toByteArray();

            var in = new DecodingInputStream(encoded);
            assertEquals(str.getBytes(StandardCharsets.UTF_8).length, in.decodeIntLE());

            in = new DecodingInputStream(encoded);
            assertEquals(expected, in.decodeStr());
            assertEquals(following, in.decodeStr());
            assertEquals(0, in.available());
        }

        // A malformed string must also not disturb later strings when it comes from the
        // middle of a longer sequence which reuses the same encoder.
        var out = new EncodingOutputStream();
        for (String str : malformed) {
            out.encodeStr(str);
            out.encodeStr("ok");
        }
        var in = new DecodingInputStream(out.toByteArray());
        for (String str : malformed) {
            assertEquals(new String(str.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8),
                         in.decodeStr());
            assertEquals("ok", in.decodeStr());
        }
        assertEquals(0, in.available());
    }

    @Test
    public void mapRoundTrip() throws Exception {
        var map = new LinkedHashMap<String, String>();
        map.put("name", "\u00fcber");
        map.put("path", "/tmp/caf\u00e9/\u4e2d\u6587");
        map.put("plain", "value");
        map.put("", "");

        var out = new EncodingOutputStream();
        out.encodeMap(map);

        var in = new DecodingInputStream(out.toByteArray());
        assertEquals(map, in.decodeMap());
        assertEquals(0, in.available());
    }

    @Test
    public void emptyMapRoundTrip() throws Exception {
        var out = new EncodingOutputStream();
        out.encodeMap(Map.of());
        var in = new DecodingInputStream(out.toByteArray());
        assertTrue(in.decodeMap().isEmpty());
        assertEquals(0, in.available());
    }

    @Test
    public void optionsRoundTrip() throws Exception {
        // This is the format used when exchanging snapshot options over a socket.
        var map = new LinkedHashMap<String, String>();
        map.put("name", "\u00fcber");
        map.put("k", "v");

        var enc = new OptionsEncoder();
        enc.encodeIntLE(0); // encoding format
        enc.encodeMap(map);

        var bout = new ByteArrayOutputStream();
        enc.writeTo(bout);

        // Extra data which follows must not be consumed by the decoder.
        bout.write(0x7f);

        var bin = new ByteArrayInputStream(bout.toByteArray());
        var dec = new OptionsDecoder(bin);

        assertEquals(0, dec.decodeIntLE());
        assertEquals(map, dec.decodeMap());
        assertEquals(0, dec.available());
        assertEquals(0x7f, bin.read());
        assertEquals(-1, bin.read());
    }
}
