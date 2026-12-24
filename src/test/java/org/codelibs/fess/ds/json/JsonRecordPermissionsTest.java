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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.CrawlingConfig;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.opensearch.config.exentity.FailureUrl;
import org.codelibs.fess.script.ScriptEngineFactory;
import org.codelibs.fess.script.javascript.JavaScriptEngine;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/** {@code role.user_pointer} / {@code role.group_pointer}: document roles read from each record. */
public class JsonRecordPermissionsTest extends UnitDsTestCase {

    private JsonDataStore dataStore;
    private final List<Map<String, Object>> stored = new ArrayList<>();

    @Override
    protected String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Override
    public void setUp(final TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
        dataStore = new JsonDataStore();
        stored.clear();
        final SystemHelper helper = new SystemHelper();
        ComponentUtil.register(helper, "systemHelper");
        final PermissionHelper permissionHelper = new PermissionHelper() {
            {
                this.systemHelper = helper;
            }
        };
        ComponentUtil.register(permissionHelper, "permissionHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());
        ComponentUtil.register(new ScriptEngineFactory(), "scriptEngineFactory");
        new JavaScriptEngine().register();
    }

    @Test
    public void test_rolesOfTheRecordReplaceTheConfiguredPermissions() throws IOException {
        crawl("[{\"id\":\"1\",\"acl\":{\"users\":\"alice\",\"groups\":[\"dev\",42]}}]", "role.user_pointer", "/acl/users",
                "role.group_pointer", "/acl/groups");

        assertEquals("[[1alice, 2dev, 242]]", roles());
    }

    @Test
    public void test_defaultPermissionsAreAddedToEveryDocument() throws IOException {
        crawl("[{\"id\":\"1\",\"user\":\"alice\"},{\"id\":\"2\"}]", "role.user_pointer", "/user", "default_permissions",
                "{role}admin, {group}staff");

        assertEquals("[[1alice, Radmin, 2staff], [Radmin, 2staff]]", roles());
    }

    /** Without a value a document is hidden, not readable by guests. */
    @Test
    public void test_recordWithoutRolesGetsNone() throws IOException {
        crawl("[{\"id\":\"1\",\"user\":\"\"},{\"id\":\"2\",\"user\":null},{\"id\":\"3\"}]", "role.user_pointer", "/user");

        assertEquals("[[], [], []]", roles());
    }

    @Test
    public void test_unusableValuesAreSkipped() throws IOException {
        crawl("[{\"id\":\"1\",\"users\":[\"DOMAIN\\\\guest\",{\"name\":\"bob\"},[\"carol\"],true,\"alice\"]}]", "role.user_pointer",
                "/users");

        assertEquals("[[1alice]]", roles());
    }

    @Test
    public void test_roleScriptOverridesTheRecordRoles() throws IOException {
        final Map<String, String> scriptMap = script();
        scriptMap.put("role", "custom");

        crawl(scriptMap, "[{\"id\":\"1\",\"user\":\"alice\",\"custom\":\"Rcustom\"}]", "role.user_pointer", "/user");

        assertEquals("[Rcustom]", roles());
    }

    @Test
    public void test_withoutPointersTheConfiguredPermissionsStay() throws IOException {
        crawl("[{\"id\":\"1\",\"user\":\"alice\"}]", "default_permissions", "{role}admin");

        assertEquals("[[Rguest]]", roles());
    }

    @Test
    public void test_invalidPointerFailsTheCrawl() throws IOException {
        try {
            crawl("[{\"id\":\"1\"}]", "role.user_pointer", "user");
            fail("the crawl must fail");
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("role.user_pointer"));
        }
        assertEquals(0, stored.size());
    }

    /** A mistyped entry, a denial above all, must not be dropped. */
    @Test
    public void test_unusableDefaultPermissionFailsTheCrawl() throws IOException {
        try {
            crawl("[{\"id\":\"1\"}]", "role.user_pointer", "/user", "default_permissions", "{role}admin,{user}");
            fail("the crawl must fail");
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("default_permissions"));
        }
        assertEquals(0, stored.size());
    }

    private void crawl(final String json, final String... values) throws IOException {
        crawl(script(), json, values);
    }

    private void crawl(final Map<String, String> scriptMap, final String json, final String... values) throws IOException {
        final Path file = Files.createTempFile("records", ".json");
        Files.writeString(file, json);
        final DataStoreParams params = new DataStoreParams();
        params.put("files", file.toString());
        for (int i = 0; i < values.length; i += 2) {
            params.put(values[i], values[i + 1]);
        }
        // the admin UI pre-fills the Permissions field with the guest role
        final Map<String, Object> defaultDataMap = new HashMap<>();
        defaultDataMap.put("role", List.of("Rguest"));
        dataStore.storeData(new DataConfig(), new IndexUpdateCallback() {
            @Override
            public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
                stored.add(dataMap);
            }

            @Override
            public long getDocumentSize() {
                return stored.size();
            }

            @Override
            public long getExecuteTime() {
                return 0L;
            }

            @Override
            public void commit() {
                // nothing to commit
            }
        }, params, scriptMap, defaultDataMap);
    }

    private static Map<String, String> script() {
        final Map<String, String> scriptMap = new HashMap<>();
        scriptMap.put("url", "id");
        return scriptMap;
    }

    private String roles() {
        return stored.stream().map(m -> m.get("role")).toList().toString();
    }
}
