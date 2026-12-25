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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;

import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.CrawlingInfoHelper;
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

/** {@code role.user_pointer} / {@code role.group_pointer}: the roles offered to the script as {@code json.roles}. */
public class JsonRecordPermissionsTest extends UnitDsTestCase {

    private JsonDataStore dataStore;
    private final List<Map<String, Object>> stored = new ArrayList<>();
    /** The Permissions field of the data config; the admin UI pre-fills it with the guest role. */
    private List<String> configured;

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
        configured = List.of("Rguest");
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
        ComponentUtil.register(new CrawlingInfoHelper(), "crawlingInfoHelper");
        ComponentUtil.register(new ScriptEngineFactory(), "scriptEngineFactory");
        new JavaScriptEngine().register();
    }

    @Test
    public void test_jsonRolesHoldsTheRecordNamesTheDefaultAndTheConfiguredPermissions() throws IOException {
        configured = List.of("Rconfig");

        crawl(rolesScript(), "[{\"id\":\"1\",\"acl\":{\"users\":\"alice\",\"groups\":[\"dev\",42]}}]", "role.user_pointer", "/acl/users",
                "role.group_pointer", "/acl/groups", "default_permissions", "{role}admin, {group}staff");

        assertEquals("[[1alice, 2dev, 242, Radmin, 2staff, Rconfig]]", roles());
    }

    /** The names are only offered: the role line of the script decides whether to use them. */
    @Test
    public void test_withoutAReferenceTheConfiguredPermissionsApply() throws IOException {
        configured = List.of("Rconfig");

        crawl("[{\"id\":\"1\",\"user\":\"alice\"}]", "role.user_pointer", "/user", "default_permissions", "{role}admin");

        assertEquals("[[Rconfig]]", roles());
    }

    @Test
    public void test_recordNamingNobodyGetsTheDefaultAndTheConfiguredPermissionsOnly() throws IOException {
        final String json = "[{\"id\":\"1\",\"user\":\"\"},{\"id\":\"2\",\"user\":null},{\"id\":\"3\"}]";
        configured = List.of("Rconfig");
        crawl(rolesScript(), json, "role.user_pointer", "/user", "default_permissions", "{role}admin");
        assertEquals("[[Radmin, Rconfig], [Radmin, Rconfig], [Radmin, Rconfig]]", roles());

        stored.clear();
        configured = List.of();
        crawl(rolesScript(), json, "role.user_pointer", "/user");
        assertEquals("[[], [], []]", roles());
    }

    @Test
    public void test_unusableValuesAreSkipped() throws IOException {
        configured = List.of();

        crawl(rolesScript(), "[{\"id\":\"1\",\"users\":[\"DOMAIN\\\\guest\",{\"name\":\"bob\"},[\"carol\"],true,\"alice\"]}]",
                "role.user_pointer", "/users");

        assertEquals("[[1alice]]", roles());
    }

    /** A record cannot set the roles itself by having a field of the same name. */
    @Test
    public void test_jsonFieldsOfARecordDoNotReplaceTheRoles() throws IOException {
        configured = List.of();
        final Map<String, String> scriptMap = rolesScript();
        scriptMap.put("title", "json.title");

        crawl(scriptMap, "[{\"id\":\"1\",\"user\":\"alice\",\"json\":{\"title\":\"t\",\"roles\":[\"Rguest\"]},\"json.roles\":[\"Rguest\"]},"
                + "{\"id\":\"2\",\"user\":\"bob\",\"json\":\"text\"}]", "role.user_pointer", "/user");

        assertEquals("[[1alice], [1bob]]", roles());
        assertEquals("t", stored.get(0).get("title"));
    }

    @Test
    public void test_withoutPointersAJsonFieldOfARecordIsReadAsBefore() throws IOException {
        crawl(rolesScript(), "[{\"id\":\"1\",\"json\":{\"roles\":\"Rcustom\"}}]", "default_permissions", "{role}admin");

        assertEquals("[Rcustom]", roles());
    }

    @Test
    public void test_guestRoleInJsonRolesIsWarned() {
        final List<String> warnings = warnings(() -> crawlUnchecked(rolesScript(), "[{\"id\":\"1\"}]", "role.user_pointer", "/user"));

        assertEquals(1, warnings.size());
        assertTrue(warnings.get(0), warnings.get(0).contains("json.roles holds the guest role(s) [Rguest]"));
    }

    @Test
    public void test_pointersWhichNoScriptUsesAreWarned() {
        final List<String> warnings = warnings(() -> crawlUnchecked(script(), "[{\"id\":\"1\"}]", "role.user_pointer", "/user"));

        assertEquals(1, warnings.size());
        assertTrue(warnings.get(0), warnings.get(0).contains("role=json.roles"));
    }

    @Test
    public void test_keepExpiresDocsIsOffWhileTheRolesAreUsedAndOnlyUrlsAreRead() {
        final String urls = "urls=http://localhost/a\nrole.user_pointer=/user";
        assertEquals("false", keepExpiresDocs(urls, "role=json.roles"));
        assertEquals("true", keepExpiresDocs(urls + "\nkeep_expires_docs=true", "role=json.roles"));
        assertNull("no reference", keepExpiresDocs(urls, "url=id"));
        assertNull("no pointer", keepExpiresDocs("urls=http://localhost/a", "role=json.roles"));
        // a missing file does not fail a crawl, which would then remove every document
        assertNull("files", keepExpiresDocs("files=/tmp/a.json\nrole.user_pointer=/user", "role=json.roles"));
        assertNull("files and urls", keepExpiresDocs(urls + "\nfiles=/tmp/a.json", "role=json.roles"));
        assertNull("directories and urls", keepExpiresDocs(urls + "\ndirectories=/tmp", "role=json.roles"));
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
        params.put("scriptType", "javascript");
        for (int i = 0; i < values.length; i += 2) {
            params.put(values[i], values[i + 1]);
        }
        final Map<String, Object> defaultDataMap = new HashMap<>();
        defaultDataMap.put("role", configured);
        dataStore.storeData(new DataConfig(), callback(), params, scriptMap, defaultDataMap);
    }

    private IndexUpdateCallback callback() {
        return new IndexUpdateCallback() {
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
        };
    }

    private void crawlUnchecked(final Map<String, String> scriptMap, final String json, final String... values) {
        try {
            crawl(scriptMap, json, values);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private String keepExpiresDocs(final String handlerParameter, final String handlerScript) {
        final DataConfig dataConfig = new DataConfig();
        dataConfig.setHandlerParameter(handlerParameter);
        dataConfig.setHandlerScript(handlerScript);
        dataConfig.setBoost(1.0f);
        final JsonDataStore store = new JsonDataStore() {
            @Override
            protected void storeData(final DataConfig config, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap) {
                // only the parameters are of interest
            }
        };
        final DataStoreParams initParamMap = new DataStoreParams();
        store.store(dataConfig, callback(), initParamMap);
        return initParamMap.getAsString("keep_expires_docs");
    }

    private static List<String> warnings(final Runnable action) {
        final List<String> messages = new CopyOnWriteArrayList<>();
        final AbstractAppender appender = new AbstractAppender("recordPermissionsCapture", null, null, true, Property.EMPTY_ARRAY) {
            @Override
            public void append(final LogEvent event) {
                if (event.getLevel() == Level.WARN) {
                    messages.add(event.getMessage().getFormattedMessage());
                }
            }
        };
        appender.start();
        final List<org.apache.logging.log4j.core.Logger> loggers = Stream.of(JsonDataStore.class, RecordPermissions.class)
                .map(c -> (org.apache.logging.log4j.core.Logger) LogManager.getLogger(c))
                .toList();
        final List<Level> levels = loggers.stream().map(org.apache.logging.log4j.core.Logger::getLevel).toList();
        loggers.forEach(logger -> {
            logger.addAppender(appender);
            logger.setLevel(Level.WARN);
        });
        try {
            action.run();
        } finally {
            for (int i = 0; i < loggers.size(); i++) {
                loggers.get(i).setLevel(levels.get(i));
                loggers.get(i).removeAppender(appender);
            }
            appender.stop();
        }
        return messages;
    }

    private static Map<String, String> script() {
        final Map<String, String> scriptMap = new HashMap<>();
        scriptMap.put("url", "id");
        return scriptMap;
    }

    private static Map<String, String> rolesScript() {
        final Map<String, String> scriptMap = script();
        scriptMap.put("role", "json.roles");
        return scriptMap;
    }

    private String roles() {
        return stored.stream().map(m -> m.get("role")).toList().toString();
    }
}
