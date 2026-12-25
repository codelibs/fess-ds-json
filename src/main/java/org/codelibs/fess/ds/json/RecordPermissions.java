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

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.util.ComponentUtil;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The roles of a document, offered to the crawl script as {@code json.roles}: the users and groups its
 * record names, {@code default_permissions}, and the Permissions field of the data config. A record
 * naming nobody gets the latter two only.
 */
public class RecordPermissions {

    private static final Logger logger = LogManager.getLogger(RecordPermissions.class);

    protected static final String USER_POINTER_PARAM = "role.user_pointer";

    protected static final String GROUP_POINTER_PARAM = "role.group_pointer";

    protected static final String DEFAULT_PERMISSIONS_PARAM = "default_permissions";

    private final ObjectMapper objectMapper = new ObjectMapper();

    private final JsonPointer userPointer;

    private final JsonPointer groupPointer;

    private final List<String> defaultRoles = new ArrayList<>();

    /** Skipped values are reported once per crawl, not once per record. */
    private boolean skipReported;

    private RecordPermissions(final JsonPointer userPointer, final JsonPointer groupPointer, final String defaultPermissions) {
        this.userPointer = userPointer;
        this.groupPointer = groupPointer;
        if (StringUtil.isNotBlank(defaultPermissions)) {
            final PermissionHelper permissionHelper = ComponentUtil.getPermissionHelper();
            for (final String permission : defaultPermissions.split(",")) {
                final String role = permissionHelper.encode(permission.trim());
                if (StringUtil.isNotBlank(role)) {
                    defaultRoles.add(role);
                } else if (StringUtil.isNotBlank(permission)) {
                    throw new DataStoreException(DEFAULT_PERMISSIONS_PARAM + " has an entry which is not a permission: " + permission);
                }
            }
        }
    }

    /**
     * Reads the permission settings.
     *
     * @param paramMap the data store parameters
     * @return the settings, or {@code null} if no pointer is set
     * @throws DataStoreException if a pointer is not a JSON Pointer
     */
    public static RecordPermissions of(final DataStoreParams paramMap) {
        final JsonPointer userPointer = compile(paramMap, USER_POINTER_PARAM);
        final JsonPointer groupPointer = compile(paramMap, GROUP_POINTER_PARAM);
        if (userPointer == null && groupPointer == null) {
            if (StringUtil.isNotBlank(paramMap.getAsString(DEFAULT_PERMISSIONS_PARAM))) {
                logger.warn("{} is ignored because neither {} nor {} is set.", DEFAULT_PERMISSIONS_PARAM, USER_POINTER_PARAM,
                        GROUP_POINTER_PARAM);
            }
            return null;
        }
        return new RecordPermissions(userPointer, groupPointer, paramMap.getAsString(DEFAULT_PERMISSIONS_PARAM));
    }

    private static JsonPointer compile(final DataStoreParams paramMap, final String name) {
        final String value = paramMap.getAsString(name);
        if (StringUtil.isBlank(value)) {
            return null;
        }
        try {
            return JsonPointer.compile(value.trim());
        } catch (final IllegalArgumentException e) {
            throw new DataStoreException(name + " is not a JSON Pointer: " + value, e);
        }
    }

    /**
     * Tells whether a pointer is set, without checking it.
     *
     * @param paramMap the data store parameters
     * @return {@code true} if the records are to be asked for names
     */
    public static boolean isSet(final DataStoreParams paramMap) {
        return StringUtil.isNotBlank(paramMap.getAsString(USER_POINTER_PARAM))
                || StringUtil.isNotBlank(paramMap.getAsString(GROUP_POINTER_PARAM));
    }

    /**
     * Returns the encoded {@code default_permissions}.
     *
     * @return the roles, possibly none
     */
    public List<String> getDefaultRoles() {
        return defaultRoles;
    }

    /**
     * Returns the roles of the document of a record.
     *
     * @param record the record
     * @param configRoles the roles of the Permissions field of the data config
     * @return the roles, possibly none
     */
    public List<String> resolve(final Map<String, Object> record, final List<String> configRoles) {
        final JsonNode node = objectMapper.valueToTree(record);
        final SystemHelper systemHelper = ComponentUtil.getSystemHelper();
        final Set<String> roles = new LinkedHashSet<>();
        add(roles, node, userPointer, systemHelper::getSearchRoleByUser);
        add(roles, node, groupPointer, systemHelper::getSearchRoleByGroup);
        roles.addAll(defaultRoles);
        roles.addAll(configRoles);
        return new ArrayList<>(roles);
    }

    private void add(final Set<String> roles, final JsonNode record, final JsonPointer pointer, final Function<String, String> toRole) {
        if (pointer == null) {
            return;
        }
        final JsonNode value = record.at(pointer);
        if (value.isArray()) {
            value.forEach(v -> addName(roles, v, pointer, toRole));
        } else {
            addName(roles, value, pointer, toRole);
        }
    }

    private void addName(final Set<String> roles, final JsonNode value, final JsonPointer pointer, final Function<String, String> toRole) {
        if (value.isMissingNode() || value.isNull()) {
            return;
        }
        // the value itself is not logged: it names a person or a group
        if (!value.isTextual() && !value.isNumber()) {
            reportSkip(pointer, "is neither a string nor a number");
            return;
        }
        final String name = value.asText().trim();
        if (name.indexOf('\\') >= 0) {
            // Fess may drop the part before a backslash, which would turn it into another account
            reportSkip(pointer, "contains a backslash");
            return;
        }
        if (!name.isEmpty()) {
            roles.add(toRole.apply(name));
        }
    }

    private void reportSkip(final JsonPointer pointer, final String reason) {
        if (skipReported) {
            logger.debug("Skipping a value at {} which {}.", pointer, reason);
        } else {
            skipReported = true;
            logger.warn("Skipping a value at {} which {}. Further ones are logged at debug level.", pointer, reason);
        }
    }
}
