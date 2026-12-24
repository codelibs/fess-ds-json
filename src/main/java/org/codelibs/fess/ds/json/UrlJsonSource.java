/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fess.ds.json;

import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;

import org.codelibs.curl.CurlException;
import org.codelibs.curl.CurlResponse;

/**
 * A {@link JsonSource} backed by one HTTP response. The response belongs to the caller, which reads
 * the next page from it after the records and closes it.
 */
public class UrlJsonSource implements JsonSource {

    private final String name;

    private final CurlResponse response;

    public UrlJsonSource(final String name, final CurlResponse response) {
        this.name = name;
        this.response = response;
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public long getLastModified() {
        return 0L;
    }

    @Override
    public InputStream openStream() throws IOException {
        final InputStream in;
        try {
            in = response.getContentAsStream();
        } catch (final CurlException e) {
            throw new IOException("Failed to read the response of " + name + ".");
        }
        final PushbackInputStream pushback = new PushbackInputStream(in);
        final int first = pushback.read();
        if (first < 0) {
            pushback.close();
            throw new IOException(name + " returned an empty response.");
        }
        pushback.unread(first);
        return pushback;
    }

    @Override
    public void close() {
        // the response is closed by its owner
    }
}
